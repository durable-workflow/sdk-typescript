// Child workflow retry policies: the `retry_policy` field of
// `start_child_workflow`, the capability it needs, the options checked
// before sending, and replay of every shape Native records for a retried
// child (checked against Native 3.71.0): a `ChildRunStarted` per retry, and
// one outcome, of the last run, at the end.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  ChildWorkflowFailure,
  defineWorkflow,
  replay,
  type Step,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const child = defineWorkflow('test.child-retry.child', async () => 'ok');
const policy = { maxAttempts: 3, backoffSeconds: [1, 5], nonRetryableErrorTypes: ['FatalError'] };

const parent = defineWorkflow('test.child-retry.parent', async (ctx) => {
  try {
    return await ctx.child(child, { workflowId: 'kid', retryPolicy: policy });
  } catch (error) {
    if (error instanceof ChildWorkflowFailure) {
      return { failed: error.message, failureType: error.failureType, childRunId: error.childRunId };
    }
    throw error;
  }
}) as Definition;

function enabled() {
  return options({ capabilities: { ...capabilities(), child_workflow_retry_policy: true } });
}

function commands(result: ActivationResult | undefined): Array<Record<string, unknown>> {
  return (result?.steps ?? []).flatMap((step: Step) => (step.kind === 'command' ? [{ sequence: step.sequence, ...step.command }] : []));
}

/** The parent's history after its first task, as Native records a child call with a retry policy. */
function started(): History {
  return new History()
    .add('ChildWorkflowScheduled', {
      sequence: 1,
      child_workflow_type: child.name,
      child_workflow_instance_id: 'kid',
      child_workflow_run_id: 'run-a',
      retry_policy: { snapshot_version: 1, max_attempts: 3, backoff_seconds: [1, 5], non_retryable_error_types: ['FatalError'] },
    })
    .add('ChildRunStarted', { sequence: 1, child_workflow_instance_id: 'kid', child_workflow_run_id: 'run-a', child_run_number: 1 });
}

/** Native's record of a retry: a new run of the same child, with no workflow task for the parent. */
function retried(history: History, run: string, attempt: number): History {
  return history.add('ChildRunStarted', {
    sequence: 1,
    child_workflow_instance_id: 'kid',
    child_workflow_run_id: run,
    child_run_number: attempt,
    retry_attempt: attempt,
    retry_of_child_workflow_run_id: 'run-a',
    retry_backoff_seconds: 1,
  });
}

describe('child workflow retry policies', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`sends retry_policy on start_child_workflow (${mode})`, async () => {
      const { results } = await drive(parent, [(h) => h.childCompleted(1, 'done')], enabled(), mode);
      assert.deepEqual(commands(results[0]), [
        {
          sequence: 1,
          type: 'start_child_workflow',
          workflow_type: child.name,
          arguments: [],
          workflow_id: 'kid',
          retry_policy: { max_attempts: 3, backoff_seconds: [1, 5], non_retryable_error_types: ['FatalError'] },
        },
      ]);
      assert.equal(results[1]?.outcome, 'completed');
    });
  }

  test('a policy without attempts sends max_attempts 1, as for an activity', async () => {
    const once = defineWorkflow('test.child-retry.once', async (ctx) => ctx.child(child, { retryPolicy: {} })) as Definition;
    const run = new WorkflowRun(once, enabled());
    try {
      const result = await run.activate(new History().events);
      assert.deepEqual(commands(result)[0]?.['retry_policy'], { max_attempts: 1 });
    } finally {
      run.dispose();
    }
  });

  test('a child with a retry policy is refused before anything is sent when the Server does not advertise it', async () => {
    const run = new WorkflowRun(parent, options());
    try {
      const result = await run.activate(new History().events);
      assert.equal(result.outcome, 'refused');
      assert.deepEqual(result.steps, []);
      assert.equal(result.outcome === 'refused' ? result.refusal.kind : null, 'unsupported_capability');
      assert.equal(result.outcome === 'refused' ? result.refusal.capability : null, 'child_workflow_retry_policy');
    } finally {
      run.dispose();
    }
    // A child without a policy needs no capability.
    const plain = defineWorkflow('test.child-retry.plain', async (ctx) => ctx.child(child)) as Definition;
    const other = new WorkflowRun(plain, options());
    try {
      assert.equal((await other.activate(new History().events)).outcome, 'open');
    } finally {
      other.dispose();
    }
  });

  test('a child grouped with a retry policy is gated too', async () => {
    const grouped = defineWorkflow('test.child-retry.grouped', async (ctx) =>
      ctx.all([(m) => m.child(child, { retryPolicy: policy }), (m) => m.child(child)]),
    ) as Definition;
    const run = new WorkflowRun(grouped, options());
    try {
      const result = await run.activate(new History().events);
      assert.equal(result.outcome === 'refused' ? result.refusal.capability : null, 'child_workflow_retry_policy');
      assert.deepEqual(result.steps, []);
    } finally {
      run.dispose();
    }
    const allowed = new WorkflowRun(grouped, enabled());
    try {
      const result = await allowed.activate(new History().events);
      assert.deepEqual(
        commands(result).map((command) => command['retry_policy'] ?? null),
        [{ max_attempts: 3, backoff_seconds: [1, 5], non_retryable_error_types: ['FatalError'] }, null],
      );
    } finally {
      allowed.dispose();
    }
  });

  test('recorded retries replay on any Server: waiting through a retry, then the retried run completing', async () => {
    // No capability: a recorded child replays without one.
    const waiting = await replay(parent, retried(started(), 'run-b', 2).events, { capabilities: {} });
    assert.equal(waiting.outcome, 'open', JSON.stringify(waiting));
    assert.deepEqual(waiting.steps, []);
    const done = await replay(parent, retried(started(), 'run-b', 2).add('ChildRunCompleted', { sequence: 1, child_workflow_run_id: 'run-b', output: 'second' }).events, {
      capabilities: {},
    });
    assert.equal(done.outcome, 'completed');
    assert.equal((done as { result: unknown }).result, 'second');
  });

  test('a child that exhausts its attempts fails with the last run', async () => {
    const history = retried(retried(started(), 'run-b', 2), 'run-c', 3).add('ChildRunFailed', {
      sequence: 1,
      child_workflow_instance_id: 'kid',
      child_workflow_run_id: 'run-c',
      child_run_number: 3,
      message: 'run 3 failed',
      exception_type: 'Flaky',
    });
    const result = await replay(parent, history.events, { capabilities: {} });
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual((result as { result: unknown }).result, { failed: 'run 3 failed', failureType: 'Flaky', childRunId: 'run-c' });
  });

  test('a non-retryable failure fails the first run with no retry', async () => {
    const history = started().add('ChildRunFailed', {
      sequence: 1,
      child_workflow_instance_id: 'kid',
      child_workflow_run_id: 'run-a',
      message: 'fatal',
      exception_type: 'FatalError',
    });
    const result = await replay(parent, history.events, { capabilities: {} });
    assert.deepEqual((result as { result: unknown }).result, { failed: 'fatal', failureType: 'FatalError', childRunId: 'run-a' });
  });

  test('retry policies are checked before anything is sent', async () => {
    const bad: unknown[] = [
      null,
      { maxAttempts: 0 },
      { maxAttempts: 1.5 },
      { backoffSeconds: [-1] },
      { backoffSeconds: 'soon' },
      { nonRetryableErrorTypes: [''] },
      { nonRetryableErrorTypes: [7] },
    ];
    for (const retryPolicy of bad) {
      const definition = defineWorkflow('test.child-retry.bad', async (ctx) => ctx.child(child, { retryPolicy: retryPolicy as never })) as Definition;
      const run = new WorkflowRun(definition, enabled());
      try {
        const result = await run.activate(new History().events);
        assert.equal(result.outcome, 'failed', JSON.stringify(retryPolicy));
        assert.match(String(commands(result)[0]?.['message']), /retryPolicy/);
      } finally {
        run.dispose();
      }
    }
  });
});
