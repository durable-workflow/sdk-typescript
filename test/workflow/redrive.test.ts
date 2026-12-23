// Redrive on the workflow side: a workflow defined with a revision, the
// fail_workflow boundary an escaped activity failure names, and replay of a
// redriven run's history, whose reused steps Native copied from the failed
// run (an activity result without its ActivityScheduled, a fired timer, a
// side effect and a version marker).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  ActivityFailure,
  defineActivity,
  defineWorkflow,
  type HistoryEvent,
  replay,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { definitionFingerprint } from '../../src/workflow/references.ts';

const prepare = defineActivity<[string], string>('test.prepare');
const charge = defineActivity<[string], string>('test.charge');

type AnyDefinition = WorkflowDefinition<readonly unknown[], unknown>;

const SOURCE = 'run-1';
const RUN = 'run-2';

function events(list: Array<[string, Record<string, unknown>]>): HistoryEvent[] {
  return list.map(([event_type, payload], index) => ({
    sequence: index + 1,
    id: `event-${index + 1}`,
    event_type,
    payload,
    recorded_at: new Date(Date.parse('2026-12-20T00:00:00Z') + index * 1000).toISOString(),
  }));
}

function steps(result: ActivationResult): Array<Record<string, unknown>> {
  return result.steps.map((step) => (step.kind === 'command' ? { ...step.command } : { kind: step.kind }));
}

/** The start of a run Native redrove from SOURCE at step 3. */
const redriveStart: Array<[string, Record<string, unknown>]> = [
  ['StartAccepted', { workflow_run_id: RUN, outcome: 'redriven' }],
  [
    'WorkflowStarted',
    {
      workflow_instance_id: 'order-1',
      workflow_run_id: RUN,
      workflow_definition_fingerprint: 'revision:v1:r1',
      workflow_definition_fingerprint_source: 'worker',
      continued_from_run_id: SOURCE,
      resume_step_sequence: 3,
      recovery_kind: 'redrive',
      replayed_started_at: '2026-12-19T23:59:00.000+00:00',
    },
  ],
];

/** The steps a legacy redrive copies: the activity result alone, then both halves of the fired timer. */
const reusedPrefix: Array<[string, Record<string, unknown>]> = [
  [
    'ActivityCompleted',
    {
      activity_execution_id: 'ax-new',
      activity_type: 'test.prepare',
      sequence: 1,
      result: 'prepared o1',
      payload_codec: 'avro',
      reused_from_run_id: SOURCE,
      reused_activity_execution_id: 'ax-1',
      reused_recorded_at: '2026-12-19T23:59:01.000+00:00',
    },
  ],
  ['TimerScheduled', { sequence: 2, delay_seconds: 1, timer_id: 'timer-new' }],
  ['TimerFired', { sequence: 2, delay_seconds: 1, timer_id: 'timer-new', reused_from_run_id: SOURCE, reused_recorded_at: '2026-12-19T23:59:03.000+00:00' }],
];

const live: Array<[string, Record<string, unknown>]> = [
  ['ActivityScheduled', { sequence: 3, activity_type: 'test.charge', activity_execution_id: 'ax-3' }],
  ['ActivityStarted', { sequence: 3, activity_type: 'test.charge', activity_execution_id: 'ax-3' }],
  ['ActivityCompleted', { sequence: 3, activity_type: 'test.charge', activity_execution_id: 'ax-3', result: 'charged' }],
  ['WorkflowCompleted', { output: ['prepared o1', 'charged'] }],
];

function order(): AnyDefinition {
  return defineWorkflow(
    'test.order',
    async (ctx, id: string) => {
      ctx.logger.info('start', {});
      const prepared = await ctx.activity(prepare, id);
      await ctx.sleep(1);
      ctx.logger.info('charging', {});
      const charged = await ctx.activity(charge, prepared);
      return [prepared, charged];
    },
    { revision: 'r1' },
  ) as unknown as AnyDefinition;
}

function logger(records: string[]) {
  return { info: (message: string) => records.push(message) };
}

describe('workflow revisions', () => {
  test('a revision is checked and becomes the revision:v1 fingerprint', () => {
    const revised = defineWorkflow('test.revised', async () => 1, { revision: 'orders-2026.12_b' });
    assert.equal(revised.revision, 'orders-2026.12_b');
    assert.equal(definitionFingerprint(revised), 'revision:v1:orders-2026.12_b');
    const plain = defineWorkflow('test.plain', async () => 1);
    assert.equal(plain.revision, null);
    assert.equal(definitionFingerprint(plain), null);
    assert.ok(Object.isFrozen(revised));
    for (const revision of ['', '-starts-with-hyphen', 'has space', 'x'.repeat(129), 'é', 7 as unknown as string]) {
      assert.throws(() => defineWorkflow('test.bad', async () => 1, { revision }), TypeError, JSON.stringify(revision));
    }
    assert.equal(defineWorkflow('test.long', async () => 1, { revision: 'a'.repeat(128) }).revision, 'a'.repeat(128));
    assert.throws(() => defineWorkflow('test.bad', async () => 1, null as unknown as Record<string, never>), TypeError);
  });
});

describe('fail_workflow names the failed activity step', () => {
  const scheduled = (type: string): Array<[string, Record<string, unknown>]> => [
    ['WorkflowStarted', {}],
    ['ActivityScheduled', { sequence: 1, activity_type: type, activity_execution_id: 'ax-1' }],
    ['ActivityStarted', { sequence: 1, activity_type: type, activity_execution_id: 'ax-1' }],
  ];
  const failed = (extra: Record<string, unknown> = {}): Array<[string, Record<string, unknown>]> => [
    ...scheduled('test.charge'),
    ['ActivityFailed', { sequence: 1, activity_type: 'test.charge', activity_execution_id: 'ax-1', message: 'declined', ...extra }],
  ];

  async function failCommand(run: (error: unknown) => never, history: HistoryEvent[]): Promise<Record<string, unknown>> {
    const workflow = defineWorkflow('test.failing', async (ctx) => {
      try {
        return await ctx.activity(charge, 'card');
      } catch (error) {
        run(error);
      }
    });
    const result = await replay(workflow as unknown as AnyDefinition, history);
    assert.equal(result.outcome, 'failed');
    const [command] = steps(result);
    assert.equal(command?.['type'], 'fail_workflow');
    return command as Record<string, unknown>;
  }

  test('an escaped activity failure, as is or wrapped through cause, names its step and execution', async () => {
    const direct = await failCommand((error) => {
      throw error;
    }, events(failed()));
    assert.equal(direct['failed_step_sequence'], 1);
    assert.equal(direct['failed_activity_execution_id'], 'ax-1');
    const wrapped = await failCommand((error) => {
      throw new Error('checkout failed', { cause: new Error('payment step', { cause: error }) });
    }, events(failed()));
    assert.equal(wrapped['message'], 'checkout failed');
    assert.equal(wrapped['failed_step_sequence'], 1);
    assert.equal(wrapped['failed_activity_execution_id'], 'ax-1');
    const timedOut = await failCommand((error) => {
      throw error;
    }, events([...scheduled('test.charge'), ['ActivityTimedOut', { sequence: 1, activity_type: 'test.charge', activity_execution_id: 'ax-1', timeout_kind: 'start_to_close' }]]));
    assert.equal(timedOut['failed_step_sequence'], 1);
    assert.equal(timedOut['failed_activity_execution_id'], 'ax-1');
  });

  test('other failures name no step', async () => {
    const unrelated = await failCommand(() => {
      throw new Error('gave up');
    }, events(failed()));
    assert.equal('failed_step_sequence' in unrelated, false);
    const constructed = await failCommand(() => {
      throw new ActivityFailure('made up', 'test.charge');
    }, events(failed()));
    assert.equal('failed_step_sequence' in constructed, false);
    const anonymous = await failCommand((error) => {
      throw error;
    }, events(failed({ activity_execution_id: undefined })));
    assert.equal('failed_step_sequence' in anonymous, false);
    const looped = await failCommand(() => {
      const error = new Error('loop');
      (error as { cause?: unknown }).cause = error;
      throw error;
    }, events(failed()));
    assert.equal('failed_step_sequence' in looped, false);
  });
});

describe('a redriven run replays its reused steps', () => {
  test('the first task reuses the copied steps and schedules only the failed activity again', async () => {
    const records: string[] = [];
    const run = new WorkflowRun(order(), { input: ['o1'], logger: logger(records) });
    try {
      const result = await run.activate(events([...redriveStart, ...reusedPrefix]));
      assert.equal(result.outcome, 'open');
      assert.deepEqual(steps(result), [{ type: 'schedule_activity', activity_type: 'test.charge', arguments: ['prepared o1'] }]);
      assert.equal(result.steps[0]?.kind === 'command' ? result.steps[0].sequence : null, 3);
      // Workflow code ran the reused steps as replay; only the new step logs.
      assert.deepEqual(records, ['charging']);
      const finished = await run.activate(events([...redriveStart, ...reusedPrefix, ...live.slice(0, 3)]));
      assert.equal(finished.outcome, 'completed');
      assert.deepEqual((finished as { result: unknown }).result, ['prepared o1', 'charged']);
    } finally {
      run.dispose();
    }
  });

  test('the whole redriven history replays cold with no new steps and a silent logger', async () => {
    const records: string[] = [];
    const result = await replay(order(), events([...redriveStart, ...reusedPrefix, ...live]), { input: ['o1'], logger: logger(records) });
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(result.steps, []);
    assert.deepEqual(records, []);
  });

  test('a redrive that kept the reused ActivityScheduled replays the same way', async () => {
    const reused = { reused_from_run_id: SOURCE, reused_recorded_at: '2026-12-19T23:59:01.000+00:00' };
    const tracked: Array<[string, Record<string, unknown>]> = [
      ['ActivityScheduled', { sequence: 1, activity_type: 'test.prepare', activity_execution_id: 'ax-1', ...reused }],
      ['ActivityStarted', { sequence: 1, activity_type: 'test.prepare', activity_execution_id: 'ax-1', ...reused }],
      ['ActivityCompleted', { sequence: 1, activity_type: 'test.prepare', activity_execution_id: 'ax-1', result: 'prepared o1', ...reused }],
      ['TimerScheduled', { sequence: 2, delay_seconds: 1, timer_id: 'timer-new', ...reused }],
      ['TimerFired', { sequence: 2, delay_seconds: 1, timer_id: 'timer-new', ...reused }],
    ];
    const result = await replay(order(), events([...redriveStart, ...tracked, ...live]), { input: ['o1'] });
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(result.steps, []);
  });

  test('reused side effects and version markers are matched like recorded ones', async () => {
    const marked = defineWorkflow(
      'test.marked',
      async (ctx) => {
        const token = await ctx.sideEffect(() => 'fresh');
        const version = await ctx.getVersion('pricing', 1, 2);
        const prepared = await ctx.activity(prepare, token);
        return [token, version, prepared, await ctx.activity(charge, prepared)];
      },
      { revision: 'r1' },
    ) as unknown as AnyDefinition;
    const reused = { reused_from_run_id: SOURCE, reused_recorded_at: '2026-12-19T23:59:01.000+00:00' };
    const history = events([
      ...redriveStart,
      ['SideEffectRecorded', { sequence: 1, result: 'recorded', ...reused }],
      ['VersionMarkerRecorded', { sequence: 2, change_id: 'pricing', version: 2, min_supported: 1, max_supported: 2, ...reused }],
      ['ActivityCompleted', { sequence: 3, activity_type: 'test.prepare', activity_execution_id: 'ax-new', result: 'p', ...reused, reused_activity_execution_id: 'ax-1' }],
    ]);
    const result = await replay(marked, history);
    assert.equal(result.outcome, 'open');
    assert.deepEqual(steps(result), [{ type: 'schedule_activity', activity_type: 'test.charge', arguments: ['p'] }]);
  });

  test('a changed workflow is nondeterministic at the reused step', async () => {
    const changed = defineWorkflow('test.order', async (ctx, id: string) => {
      const charged = await ctx.activity(charge, id);
      return [charged];
    }) as unknown as AnyDefinition;
    const result = await replay(changed, events([...redriveStart, ...reusedPrefix]), { input: ['o1'] });
    assert.equal(result.outcome, 'nondeterminism', JSON.stringify(result));
    assert.match((result as { nondeterminism: { message: string } }).nondeterminism.message, /test\.prepare/);
  });

  test('a reused step that names another run, or a run that was not redriven, fails the task', async () => {
    const foreign = reusedPrefix.map(([type, payload]): [string, Record<string, unknown>] =>
      payload['reused_from_run_id'] === undefined ? [type, payload] : [type, { ...payload, reused_from_run_id: 'run-0' }],
    );
    await assert.rejects(replay(order(), events([...redriveStart, ...foreign]), { input: ['o1'] }), /reused from run run-0/);
    const plainStart: Array<[string, Record<string, unknown>]> = [['WorkflowStarted', { workflow_run_id: RUN }]];
    await assert.rejects(replay(order(), events([...plainStart, ...reusedPrefix]), { input: ['o1'] }), /reused from run run-1, which this run was not redriven from/);
  });
});
