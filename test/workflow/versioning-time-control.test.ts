// Patch deprecation, schedule origin, the history budget reading,
// continue-as-new target builds and timeout cleanup, driven through the
// scripted Server and replayed from the full history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  CancelledError,
  type CommandStep,
  defineActivity,
  defineWorkflow,
  type HistoryBudget,
  type HistoryEvent,
  replay,
  type WorkflowDefinition,
  type WorkflowTaskRoutes,
} from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const cleanup = defineActivity<[], string>('test.cleanup');
const work = defineActivity<[], string>('test.work');

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

async function replaysClean(definition: Definition, history: History | HistoryEvent[], input: unknown[] = []): Promise<ActivationResult> {
  const events = Array.isArray(history) ? history : history.events;
  const result = await replay(definition, events, options({ input }));
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'a full replay sends nothing new');
  return result;
}

describe('deprecatePatch', () => {
  const patched = defineWorkflow('test.deprecate', async (ctx) => ((await ctx.patched('change')) ? ctx.activity(work) : 'old'));
  const deprecated = defineWorkflow('test.deprecate', async (ctx) => {
    const value = await ctx.deprecatePatch('change');
    assert.equal(value, undefined);
    return ctx.activity(work);
  });

  test('a new run records the same marker patched() records', async () => {
    const { results, history } = await drive(deprecated as Definition, [(h) => h.complete(2, 'done')]);
    assert.deepEqual(commands(results[0])[0], { type: 'record_version_marker', change_id: 'change', version: 1, min_supported: -1, max_supported: 1 });
    await replaysClean(patched as Definition, history);
    await replaysClean(deprecated as Definition, history);
  });

  test("a run patched() recorded replays with deprecatePatch() in the patch's place", async () => {
    const { history } = await drive(patched as Definition, [(h) => h.complete(2, 'done')]);
    const result = await replaysClean(deprecated as Definition, history);
    assert.equal(result.outcome, 'completed');
  });

  test('a recorded marker with another change id is nondeterministic', async () => {
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'VersionMarkerRecorded', payload: { sequence: 1, change_id: 'other', version: 1 } },
    ];
    const result = await replay(deprecated as Definition, events, options());
    assert.equal(result.outcome, 'nondeterminism');
  });

  test('the change id is a wire name', async () => {
    const bad = defineWorkflow('test.deprecate-bad', async (ctx) => ctx.deprecatePatch(''));
    const result = await replay(bad as Definition, [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }], options());
    assert.equal(result.outcome, 'failed');
  });
});

describe('scheduleOrigin', () => {
  const read = defineWorkflow('test.origin', async (ctx) => ctx.scheduleOrigin());
  const started = (fire: Record<string, unknown> | null): HistoryEvent[] => [
    ...(fire === null ? [] : [{ sequence: 1, event_type: 'ScheduleTriggered', payload: fire }]),
    { sequence: fire === null ? 1 : 2, event_type: 'WorkflowStarted', payload: {} },
  ];

  test('reads the fire from the recorded ScheduleTriggered event and sends nothing', async () => {
    const result = await replay(read as Definition, started({ schedule_id: 'nightly', occurrence_time: '2026-12-21T02:00:00+00:00', trigger_number: 3 }), options());
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(commands(result), [{ type: 'complete_workflow', result: { scheduleId: 'nightly', occurrenceTime: '2026-12-21T02:00:00+00:00', triggerNumber: 3 } }]);
    const frozen = defineWorkflow('test.origin-frozen', async (ctx) => Object.isFrozen(ctx.scheduleOrigin()));
    assert.equal((await replay(frozen as Definition, started({ schedule_id: 'nightly' }), options()) as { result?: unknown }).result, true);
  });

  test('a manual trigger records no occurrence time', async () => {
    const result = await replay(read as Definition, started({ schedule_id: 'nightly', occurrence_time: null, trigger_number: 1 }), options());
    assert.deepEqual((result as { result: unknown }).result, { scheduleId: 'nightly', occurrenceTime: null, triggerNumber: 1 });
  });

  test('missing or malformed fields read as null', async () => {
    const result = await replay(read as Definition, started({ schedule_id: 'nightly', occurrence_time: '', trigger_number: -2 }), options());
    assert.deepEqual((result as { result: unknown }).result, { scheduleId: 'nightly', occurrenceTime: null, triggerNumber: null });
  });

  test('a run no schedule started has none, nor one whose event names no schedule', async () => {
    assert.equal((await replay(read as Definition, started(null), options()) as { result: unknown }).result, null);
    assert.equal((await replay(read as Definition, started({ occurrence_time: 'x' }), options()) as { result: unknown }).result, null);
  });
});

describe('historyBudget', () => {
  const twice = defineWorkflow('test.budget', async (ctx) => {
    const first = await ctx.historyBudget();
    await ctx.activity(work);
    const second = await ctx.historyBudget();
    if (second.continueAsNewRecommended) {
      return ctx.continueAsNew([]);
    }
    return { first, second };
  });

  function figures(sequence: { value: number }): WorkflowTaskRoutes {
    return {
      ...stubRoutes(),
      historyBudget: () => {
        sequence.value++;
        return sequence.value === 1
          ? { total_history_events: 2, history_size_bytes: 512, history_fan_out: 0, continue_as_new_recommended: false, history_budget_pressure: 'ok', history_budget_pressure_dimensions: [] }
          : {
              total_history_events: 9000,
              history_size_bytes: 9_000_000,
              history_fan_out: 12,
              continue_as_new_recommended: true,
              history_budget_pressure: 'continue_as_new_recommended',
              history_budget_pressure_dimensions: ['event_count', 'bogus', 'size_bytes'],
            };
      },
    };
  }

  test('records each reading as a tagged side effect with the task figures, and replay returns the recorded reading', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const calls = { value: 0 };
      const { results, history } = await drive(twice as Definition, [(h) => h.complete(2, 'done')], options({ routes: figures(calls) }), mode);
      assert.deepEqual(commands(results[0])[0], {
        type: 'record_side_effect',
        result: { type: 'durable-workflow.history-budget', event_count: 2, size_bytes: 512, fan_out: 0, continue_as_new_recommended: false, pressure: 'ok', pressure_dimensions: [] },
      });
      const second = commands(results[1]);
      assert.deepEqual(second[0], {
        type: 'record_side_effect',
        result: {
          type: 'durable-workflow.history-budget',
          event_count: 9000,
          size_bytes: 9_000_000,
          fan_out: 12,
          continue_as_new_recommended: true,
          pressure: 'continue_as_new_recommended',
          pressure_dimensions: ['event_count', 'size_bytes'],
        },
      });
      assert.equal(second[1]?.type, 'continue_as_new');
      assert.equal(results[1]?.outcome, 'continued');
      // Replay never asks for figures again.
      const before = calls.value;
      const replayed = await replay(twice as Definition, history.events, options({ routes: figures(calls) }));
      assert.equal(replayed.outcome, 'continued');
      assert.deepEqual(replayed.steps, []);
      assert.equal(calls.value, before);
    }
  });

  test('the reading is frozen and reads the figures in camel case', async () => {
    let frozen = false;
    const one = defineWorkflow('test.budget-one', async (ctx) => {
      const read = await ctx.historyBudget();
      frozen = Object.isFrozen(read) && Object.isFrozen(read.pressureDimensions);
      return read;
    });
    const calls = { value: 0 };
    const { results } = await drive(one as Definition, [], options({ routes: figures(calls) }));
    const budget = (results[0] as { result: HistoryBudget }).result;
    assert.deepEqual(budget, { eventCount: 2, sizeBytes: 512, fanOut: 0, continueAsNewRecommended: false, pressure: 'ok', pressureDimensions: [] });
    assert.ok(frozen);
  });

  test('without figures the event count is the history received and the rest is null', async () => {
    const one = defineWorkflow('test.budget-bare', async (ctx) => ctx.historyBudget());
    const { results } = await drive(one as Definition, []);
    assert.deepEqual((results[0] as { result: unknown }).result, { eventCount: 1, sizeBytes: null, fanOut: null, continueAsNewRecommended: false, pressure: null, pressureDimensions: [] });
  });

  test('the last history sequence stands in for a missing total, and a bigint figure reads as a number', async () => {
    const one = defineWorkflow('test.budget-fallback', async (ctx) => ctx.historyBudget());
    const routes: WorkflowTaskRoutes = { ...stubRoutes(), historyBudget: () => ({ last_history_sequence: 41, history_size_bytes: 10n, history_fan_out: 'many', history_budget_pressure: 'panic' }) };
    const { results } = await drive(one as Definition, [], options({ routes }));
    assert.deepEqual((results[0] as { result: unknown }).result, { eventCount: 41, sizeBytes: 10, fanOut: null, continueAsNewRecommended: false, pressure: null, pressureDimensions: [] });
  });

  test('a recorded side effect that is not a budget reading is nondeterministic', async () => {
    const one = defineWorkflow('test.budget-mismatch', async (ctx) => ctx.historyBudget());
    for (const recorded of [
      'plain value',
      { type: 'durable-workflow.history-budget', event_count: 3 },
      { type: 'other', event_count: 3, size_bytes: null, fan_out: null, continue_as_new_recommended: false, pressure: null, pressure_dimensions: [] },
      { type: 'durable-workflow.history-budget', event_count: 3, size_bytes: null, fan_out: null, continue_as_new_recommended: false, pressure: 'panic', pressure_dimensions: [] },
      { type: 'durable-workflow.history-budget', event_count: 3, size_bytes: null, fan_out: null, continue_as_new_recommended: false, pressure: null, pressure_dimensions: [], extra: 1 },
    ]) {
      const events: HistoryEvent[] = [
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'SideEffectRecorded', payload: { sequence: 1, result: recorded } },
      ];
      const result = await replay(one as Definition, events, options());
      assert.equal(result.outcome, 'nondeterminism', JSON.stringify(recorded));
    }
  });

  test('a recorded budget reading replays into a plain side effect unchanged', async () => {
    const one = defineWorkflow('test.budget-plain', async (ctx) => ctx.sideEffect(() => 'never called'));
    const value = { type: 'durable-workflow.history-budget', event_count: 3, size_bytes: null, fan_out: null, continue_as_new_recommended: false, pressure: null, pressure_dimensions: [] };
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'SideEffectRecorded', payload: { sequence: 1, result: value } },
    ];
    const result = await replay(one as Definition, events, options());
    assert.deepEqual((result as { result: unknown }).result, value);
  });
});

describe('continue-as-new target build', () => {
  const promoted = defineWorkflow('test.target', async (ctx, round: number) => {
    await ctx.sleep(1);
    return ctx.continueAsNew([round + 1], { targetBuild: 'promoted' });
  });

  test('sends target_build, and replays where it is missing', async () => {
    const negotiated = options({ input: [1] });
    const { results, history } = await drive(promoted as Definition, [(h) => h.fire(1)], negotiated);
    assert.deepEqual(commands(results[1]), [{ type: 'continue_as_new', arguments: [2], target_build: 'promoted' }]);
    const replayed = await replaysClean(promoted as Definition, history, [1]);
    assert.equal(replayed.outcome, 'continued');
  });

  test('a new continuation with a target build is refused where it is missing', async () => {
    const { results } = await drive(promoted as Definition, [(h) => h.fire(1)], options({ input: [1], missing: ['target_build'] }));
    const refused = results[1] as ActivationResult;
    assert.equal(refused.outcome, 'refused');
    assert.equal(refused.outcome === 'refused' ? refused.refusal.capability : null, 'target_build');
  });

  test("an unknown target build is a TypeError in workflow code", async () => {
    const bad = defineWorkflow('test.target-bad', async (ctx) => ctx.continueAsNew([], { targetBuild: 'latest' as never }));
    const result = await replay(bad as Definition, [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }], options());
    assert.equal(result.outcome, 'failed');
    assert.match(result.outcome === 'failed' ? result.failure.message : '', /targetBuild/);
  });
});

describe('timeout cleanup', () => {
  const escapes = defineWorkflow('test.cleanup-escapes', async (ctx) => {
    try {
      await ctx.sleep(3600);
      return 'slept';
    } catch (error) {
      assert.ok(error instanceof CancelledError);
      assert.equal(error.cancellationCause, 'timeout');
      assert.equal(error.scopeId, 'root');
      await ctx.activity(cleanup);
      throw error;
    }
  });

  test('the interruption reaches workflow code with cause timeout; when it escapes, fail_workflow carries the marker', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(escapes as Definition, [(h) => h.requestTimeoutCleanup(), (h) => h.complete(2, 'released')], options(), mode);
      assert.deepEqual(results[1]?.steps[0], { kind: 'route', route: 'deliver-cancellation', sequence: 1, call_kind: 'timer' });
      const closing = commands(results[2]);
      assert.equal(closing[0]?.type, 'fail_workflow');
      assert.deepEqual(closing[0]?.['failure'], { interruption: 'timeout_cleanup' });
      const closed = history.events.at(-1) as HistoryEvent;
      assert.equal(closed.event_type, 'WorkflowTimedOut');
      assert.equal((closed.payload['timeout_cleanup'] as Record<string, unknown>)['outcome'], 'completed');
      const replayed = await replaysClean(escapes as Definition, history);
      assert.equal(replayed.outcome, 'failed');
    }
  });

  test('the marker is there too when the time limit is reached in a cancellation scope', async () => {
    const scoped = (escapes: 'same' | 'other') =>
      defineWorkflow(`test.cleanup-scope-${escapes}`, async (ctx) => {
        try {
          await ctx.cancellationScope((scope) => scope.sleep(3600));
        } catch (error) {
          await ctx.cancellationShield(() => ctx.activity(cleanup));
          throw escapes === 'same' ? error : new Error('another error');
        }
      });
    for (const mode of ['warm', 'cold'] as const) {
      for (const [escapes, marker, outcome] of [['same', { interruption: 'timeout_cleanup' }, 'completed'], ['other', undefined, 'failed']] as const) {
        const { results, history } = await drive(scoped(escapes) as Definition, [(h) => h.requestTimeoutCleanup(), (h) => h.complete(3, 'released')], options(), mode, undefined, new History({ whole: true }));
        assert.equal(results[1]?.steps[0]?.kind === 'route' ? results[1].steps[0].route : null, 'cancellation-scopes/deliver', JSON.stringify(results[1]));
        const closing = commands(results[2]);
        assert.deepEqual([closing[0]?.type, closing[0]?.['failure']], ['fail_workflow', marker], `${escapes} ${mode}`);
        const closed = history.events.at(-1) as HistoryEvent;
        assert.deepEqual([closed.event_type, (closed.payload['timeout_cleanup'] as Record<string, unknown>)['outcome']], ['WorkflowTimedOut', outcome]);
        await replaysClean(scoped(escapes) as Definition, history);
      }
    }
  });

  test('another error, or one that wraps the interruption, carries no marker', async () => {
    for (const thrown of ['other', 'wrapped', 'copy'] as const) {
      const definition = defineWorkflow(`test.cleanup-${thrown}`, async (ctx) => {
        try {
          await ctx.sleep(3600);
        } catch (error) {
          if (thrown === 'other') {
            throw new Error('cleanup failed');
          }
          if (thrown === 'wrapped') {
            throw new Error('wrapped', { cause: error });
          }
          throw new CancelledError((error as Error).message, 'root', null, 'timeout');
        }
        return 'slept';
      });
      const { results, history } = await drive(definition as Definition, [(h) => h.requestTimeoutCleanup()]);
      const closing = commands(results[1]).at(-1);
      assert.equal(closing?.type, 'fail_workflow', thrown);
      assert.equal(closing?.['failure'], undefined, thrown);
      const closed = history.events.at(-1) as HistoryEvent;
      assert.deepEqual([closed.event_type, (closed.payload['timeout_cleanup'] as Record<string, unknown>)['outcome']], ['WorkflowTimedOut', 'failed']);
      await replaysClean(definition as Definition, history);
    }
  });

  test('a workflow that returns during cleanup closes timed out, and replay matches the timed-out close', async () => {
    const returns = defineWorkflow('test.cleanup-returns', async (ctx) => {
      try {
        await ctx.sleep(3600);
      } catch {
        return 'cleaned';
      }
      return 'slept';
    });
    const { results, history } = await drive(returns as Definition, [(h) => h.requestTimeoutCleanup()]);
    assert.deepEqual(commands(results[1]).at(-1), { type: 'complete_workflow', result: 'cleaned' });
    assert.equal(history.events.at(-1)?.event_type, 'WorkflowTimedOut');
    const replayed = await replaysClean(returns as Definition, history);
    assert.equal(replayed.outcome, 'completed');
  });

  test('a cancellation request is cause cancellation, and its escape carries its own marker', async () => {
    const cancelled = defineWorkflow('test.cleanup-cancelled', async (ctx) => {
      try {
        await ctx.sleep(3600);
      } catch (error) {
        assert.equal((error as CancelledError).cancellationCause, 'cancellation');
        throw error;
      }
      return 'slept';
    });
    const { results } = await drive(cancelled as Definition, [(h) => h.requestRunCancellation('operator')]);
    const closing = commands(results[1]).at(-1);
    assert.equal(closing?.type, 'fail_workflow');
    assert.deepEqual(closing?.['failure'], { interruption: 'cancellation' });
  });

  test('the error says who cancelled the run, why, and how long the cleanup may take', async () => {
    const seen: unknown[] = [];
    const cancelled = defineWorkflow('test.cancelled-by', async (ctx) => {
      try {
        await ctx.sleep(3600);
      } catch (error) {
        seen.push((error as CancelledError).request);
        throw error;
      }
    });
    const entry = (request: string, workflow: string) => ({ request_id: request, workflow_instance_id: workflow, workflow_run_id: `${workflow}-run` });
    const context = {
      schema: 'durable-workflow.cancellation-context/v1',
      request_id: 'run-request-1',
      root_request_id: 'request-0',
      root_workflow_instance_id: 'parent',
      root_workflow_run_id: 'parent-run',
      parent_request_id: 'request-0',
      reason: 'order withdrawn',
      requester: { type: 'auth:token', id: 'shop', label: 'Shop' },
      source: 'control_plane',
      requested_at: '2026-12-23T10:00:00.250000Z',
      cleanup_deadline_at: '2026-12-23T10:10:00.250000Z',
      lineage: [entry('request-0', 'parent'), entry('run-request-1', 'child')],
    };
    const cancel = (cancellation: unknown) => (h: Parameters<NonNullable<Parameters<typeof drive>[1]>[number]>[0]) => {
      h.requestRunCancellation('order withdrawn');
      (h.events.findLast((event) => event.event_type === 'CooperativeCancellationRequested') as HistoryEvent).payload['cancellation'] = cancellation;
    };
    const { history } = await drive(cancelled as Definition, [cancel(context)]);
    await replaysClean(cancelled as Definition, history);
    const expected = {
      requestId: 'run-request-1',
      reason: 'order withdrawn',
      requester: { type: 'auth:token', id: 'shop', label: 'Shop' },
      source: 'control_plane',
      requestedAt: new Date('2026-12-23T10:00:00.250Z'),
      cleanupDeadlineAt: new Date('2026-12-23T10:10:00.250Z'),
      lineage: [
        { requestId: 'request-0', workflowId: 'parent', runId: 'parent-run' },
        { requestId: 'run-request-1', workflowId: 'child', runId: 'child-run' },
      ],
    };
    assert.ok(seen.length >= 2);
    for (const request of seen) {
      assert.deepEqual(request, expected);
    }
    seen.length = 0;
    await drive(cancelled as Definition, [cancel({ schema: 'durable-workflow.cancellation-context/v1' })]);
    assert.deepEqual(new Set(seen), new Set([null]));
  });

  test('a timed-out close without a cleanup outcome is not a record of the workflow\'s command', async () => {
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'TimerScheduled', payload: { sequence: 1, delay_seconds: 3600 } },
      { sequence: 3, event_type: 'WorkflowTimedOut', payload: { timeout_kind: 'execution' } },
    ];
    // As for a termination, the workflow is still waiting where the Server closed the run.
    const result = await replay(escapes as Definition, events, options());
    assert.equal(result.outcome, 'open');
    assert.deepEqual(result.steps, []);
  });
});

describe("a child's timeout cleanup allowance", () => {
  const child = defineWorkflow('test.cleanup-child', async () => 'child');

  test('is sent as timeout_cleanup_seconds', async () => {
    const parent = defineWorkflow('test.cleanup-parent', async (ctx) => ctx.child(child, { executionTimeoutSeconds: 60, timeoutCleanupSeconds: 10 }));
    const { results } = await drive(parent as Definition, [], options());
    assert.equal(commands(results[0])[0]?.['timeout_cleanup_seconds'], 10);
  });

  test('a new child that reserves it is refused where it is missing', async () => {
    const parent = defineWorkflow('test.cleanup-parent-refused', async (ctx) => ctx.child(child, { runTimeoutSeconds: 60, timeoutCleanupSeconds: 10 }));
    const { results } = await drive(parent as Definition, [], options({ missing: ['timeout_cleanup'] }));
    const refused = results[0] as ActivationResult;
    assert.equal(refused.outcome, 'refused');
    assert.equal(refused.outcome === 'refused' ? refused.refusal.capability : null, 'timeout_cleanup');
  });

  test('an allowance out of range, or not shorter than every timeout, is a TypeError', async () => {
    for (const [options_, pattern] of [
      [{ executionTimeoutSeconds: 60, timeoutCleanupSeconds: 0 }, /from 1 to 86400/],
      [{ executionTimeoutSeconds: 100_000, timeoutCleanupSeconds: 86_401 }, /from 1 to 86400/],
      [{ timeoutCleanupSeconds: 10 }, /needs executionTimeoutSeconds or runTimeoutSeconds/],
      [{ executionTimeoutSeconds: 60, runTimeoutSeconds: 10, timeoutCleanupSeconds: 10 }, /each longer/],
    ] as const) {
      const parent = defineWorkflow('test.cleanup-parent-bad', async (ctx) => ctx.child(child, options_));
      const result = await replay(parent as Definition, [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }], options());
      assert.equal(result.outcome, 'failed', JSON.stringify(options_));
      assert.match(result.outcome === 'failed' ? result.failure.message : '', pattern);
    }
  });
});
