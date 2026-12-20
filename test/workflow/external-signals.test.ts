// Signals sent from workflow code (`ctx.signalExternalWorkflow`): the
// command, the recorded outcome it settles at, replay that sends nothing
// again, nondeterminism on a changed target, and the shapes refused before
// anything is sent.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  type HistoryEvent,
  replay,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowLogSink,
} from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const approve = defineSignal<[string, number]>('test.external.approve');
const work = defineActivity<[string], string>('test.external.work');

function enabled(extra: Parameters<typeof options>[0] = {}) {
  return options({ capabilities: { ...capabilities(), signal_external_workflow: true }, ...extra });
}

function commands(result: ActivationResult | undefined): Array<Record<string, unknown>> {
  return (result?.steps ?? []).flatMap((step: Step) => (step.kind === 'command' ? [{ sequence: step.sequence, ...step.command }] : []));
}

function refusal(result: ActivationResult | undefined): { kind: string; message: string; capability?: string } | undefined {
  return result?.outcome === 'refused' ? result.refusal : undefined;
}

async function firstTask(definition: Definition, runOptions = enabled()): Promise<ActivationResult> {
  const run = new WorkflowRun(definition, runOptions);
  try {
    return await run.activate(new History().events);
  } finally {
    run.dispose();
  }
}

const sender = defineWorkflow('test.external.sender', async (ctx, target: string) => {
  const before = await ctx.activity(work, 'before');
  const sent = await ctx.signalExternalWorkflow(target, approve, 'alice', 2);
  const after = await ctx.activity(work, sent.delivered ? 'delivered' : String(sent.reason));
  return { before, sent, after };
}) as Definition;

describe('ctx.signalExternalWorkflow', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`sends signal_external_workflow once and resolves with the delivered outcome (${mode})`, async () => {
      const { results } = await drive(
        sender,
        [(h) => h.complete(1, 'b'), () => undefined, (h) => h.complete(3, 'a')],
        { ...enabled(), input: ['order-7'] },
        mode,
      );
      assert.deepEqual(commands(results[1]), [
        { sequence: 2, type: 'signal_external_workflow', workflow_id: 'order-7', run_id: null, signal_name: 'test.external.approve', arguments: ['alice', 2] },
      ]);
      // The outcome arrives with the next task; the signal is not sent again.
      assert.deepEqual(commands(results[2]).map((command) => command['type']), ['schedule_activity']);
      assert.equal(commands(results[2])[0]?.['sequence'], 3);
      const last = results[3];
      assert.equal(last?.outcome, 'completed', JSON.stringify(last));
      const result = (last as { result: { sent: unknown; after: string } }).result;
      assert.deepEqual(result.sent, {
        delivered: true,
        outcome: 'delivered',
        reason: null,
        message: null,
        targetWorkflowId: 'order-7',
        targetRunId: 'target-run-1',
        signalName: 'test.external.approve',
        targetCommandId: 'target-command-2',
        targetSignalId: 'target-signal-2',
        requestId: 'workflow-signal:run-1:2',
        retained: false,
      });
      assert.equal(result.after, 'a');
    });
  }

  test('a run target and a failed outcome are a result, not an error', async () => {
    const definition = defineWorkflow('test.external.closed', async (ctx) => {
      const sent = await ctx.signalExternalWorkflow({ workflowId: 'order-8', runId: 'run-old' }, 'test.external.approve', 'bob', 1);
      return sent;
    }) as Definition;
    const history = new History();
    history.externalSignal = () => ({ outcome: 'target_closed', reason: 'historical_run', message: 'the run was continued' });
    const run = new WorkflowRun(definition, enabled());
    try {
      const first = await run.activate(history.events);
      assert.equal(commands(first)[0]?.['run_id'], 'run-old');
      history.record(first.steps);
      const outcome = (await run.activate(history.events)) as { outcome: string; result: Record<string, unknown> };
      assert.equal(outcome.outcome, 'completed');
      assert.equal(outcome.result['delivered'], false);
      assert.equal(outcome.result['outcome'], 'target_closed');
      assert.equal(outcome.result['reason'], 'historical_run');
      assert.equal(outcome.result['message'], 'the run was continued');
      assert.equal(outcome.result['targetRunId'], null);
    } finally {
      run.dispose();
    }
  });

  test('a signal and a timer sent in one task take consecutive sequences', async () => {
    const definition = defineWorkflow('test.external.with-timer', async (ctx) => {
      const sent = ctx.signalExternalWorkflow('order-9', approve, 'c', 3);
      const timer = ctx.sleep(30);
      const result = await sent;
      await timer;
      return result.delivered;
    }) as Definition;
    const { results } = await drive(definition, [() => undefined, (h) => h.fire(2)], enabled(), 'cold');
    assert.deepEqual(commands(results[0]).map((command) => [command['sequence'], command['type']]), [
      [1, 'signal_external_workflow'],
      [2, 'start_timer'],
    ]);
    assert.deepEqual(results[1]?.steps, []);
    assert.equal(results[2]?.outcome, 'completed');
  });

  test('offline replay returns the recorded result and sends nothing', async () => {
    const { history, results } = await drive(sender, [(h) => h.complete(1, 'b'), () => undefined, (h) => h.complete(3, 'a')], { ...enabled(), input: ['order-7'] });
    const replayed = await replay(sender, history.events, { input: ['order-7'] });
    assert.equal(replayed.outcome, 'completed');
    assert.deepEqual(replayed.steps, []);
    assert.deepEqual((replayed as { result: unknown }).result, (results[3] as { result: unknown }).result);
  });

  test('a changed target or signal name at the recorded sequence is nondeterminism', async () => {
    const { history } = await drive(sender, [(h) => h.complete(1, 'b'), () => undefined, (h) => h.complete(3, 'a')], { ...enabled(), input: ['order-7'] });
    const changed = await replay(sender, history.events, { input: ['order-8'] });
    assert.equal(changed.outcome, 'nondeterminism', JSON.stringify(changed));
    assert.match((changed as { nondeterminism: { message: string } }).nondeterminism.message, /signal test\.external\.approve to workflow order-8.*history records signal test\.external\.approve to workflow order-7/);
    const renamed = defineWorkflow('test.external.sender', async (ctx, target: string) => {
      await ctx.activity(work, 'before');
      await ctx.signalExternalWorkflow(target, 'test.external.other');
      return null;
    }) as Definition;
    assert.equal((await replay(renamed, history.events, { input: ['order-7'] })).outcome, 'nondeterminism');
    const removed = defineWorkflow('test.external.sender', async (ctx) => {
      await ctx.activity(work, 'before');
      return ctx.activity(work, 'skipped');
    }) as Definition;
    assert.equal((await replay(removed, history.events, { input: ['order-7'] })).outcome, 'nondeterminism');
  });

  test('a recorded request without its outcome is refused', async () => {
    const definition = defineWorkflow('test.external.lost', async (ctx) => ctx.signalExternalWorkflow('order-1', approve, 'a', 1)) as Definition;
    const events: HistoryEvent[] = [
      ...new History().events,
      {
        sequence: 2,
        id: 'event-2',
        event_type: 'ExternalSignalRequested',
        payload: { sequence: 1, target_workflow_instance_id: 'order-1', target_workflow_run_id: null, signal_name: 'test.external.approve' },
        recorded_at: new Date(0).toISOString(),
      },
    ];
    const run = new WorkflowRun(definition, enabled());
    try {
      const result = await run.activate(events);
      assert.equal(refusal(result)?.kind, 'unsupported_history_event', JSON.stringify(result));
    } finally {
      run.dispose();
    }
  });

  test('the logger writes the code after the outcome once, warm and cold', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const lines: string[] = [];
      const logger: WorkflowLogSink = { info: (message) => lines.push(message) };
      const definition = defineWorkflow('test.external.logged', async (ctx) => {
        ctx.logger.info('sending');
        const sent = await ctx.signalExternalWorkflow('order-2', approve, 'a', 1);
        ctx.logger.info(sent.delivered ? 'delivered' : 'failed');
        await ctx.sleep(1);
        ctx.logger.info('done');
      }) as Definition;
      await drive(definition, [() => undefined, (h) => h.fire(2)], enabled({ logger }), mode);
      assert.deepEqual(lines, ['sending', 'delivered', 'done'], mode);
    }
  });
});

describe('refused signalExternalWorkflow shapes', () => {
  const shapes: Array<[string, (ctx: WorkflowContext) => Promise<unknown>, string, Parameters<typeof options>[0]?]> = [
    ['a Server without the capability', (ctx) => ctx.signalExternalWorkflow('order-1', approve, 'a', 1), 'unsupported_capability', options()],
    ['a signal in a cancellation scope', (ctx) => ctx.cancellationScope((scope) => scope.signalExternalWorkflow('order-1', approve, 'a', 1)), 'unsupported_operation'],
    ['a combinator member', (ctx) => ctx.all([ctx.signalExternalWorkflow('order-1', approve, 'a', 1), ctx.sleep(1)] as never), 'unsupported_group_member'],
    [
      'two signals awaited with Promise.all',
      (ctx) => Promise.all([ctx.signalExternalWorkflow('order-1', approve, 'a', 1), ctx.signalExternalWorkflow('order-2', approve, 'b', 2)]),
      'ungrouped_concurrent_await',
    ],
  ];
  for (const [name, body, kind, runOptions] of shapes) {
    test(`${name} is refused before anything is sent`, async () => {
      const result = await firstTask(defineWorkflow(`test.external.refused.${name}`, async (ctx) => body(ctx)) as Definition, runOptions ?? enabled());
      assert.equal(refusal(result)?.kind, kind, JSON.stringify(result));
      assert.deepEqual(result.steps, []);
      if (kind === 'unsupported_capability') {
        assert.equal(refusal(result)?.capability, 'signal_external_workflow');
      }
    });
  }

  test('a signal while the run cleans up after its cancellation is refused', async () => {
    const definition = defineWorkflow('test.external.cleanup', async (ctx) => {
      try {
        await ctx.sleep(60);
      } catch (error) {
        if (error instanceof CancelledError) {
          await ctx.signalExternalWorkflow('order-1', approve, 'bye', 0);
        }
        throw error;
      }
    }) as Definition;
    const { results } = await drive(definition, [(h) => h.requestRunCancellation('stop')], enabled());
    const last = results.at(-1);
    assert.equal(refusal(last)?.kind, 'unsupported_operation', JSON.stringify(last));
    assert.match(refusal(last)?.message ?? '', /cleans up after its cancellation/);
  });

  test('a target or name the Server would refuse is a TypeError in workflow code', async () => {
    const thrown: string[] = [];
    const definition = defineWorkflow('test.external.invalid', async (ctx) => {
      for (const target of ['', '  ', 'x'.repeat(192), { workflowId: 'w', runId: '' }, { workflowId: 'w', runId: 5 }, null, '\uD800']) {
        try {
          ctx.signalExternalWorkflow(target as never, approve, 'a', 1);
        } catch (error) {
          thrown.push(error instanceof TypeError ? 'TypeError' : String(error));
        }
      }
      try {
        ctx.signalExternalWorkflow('w', 'x'.repeat(192));
      } catch (error) {
        thrown.push(error instanceof TypeError ? 'TypeError' : String(error));
      }
      return thrown.length;
    }) as Definition;
    const result = await firstTask(definition);
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(thrown, Array(8).fill('TypeError'));
  });
});
