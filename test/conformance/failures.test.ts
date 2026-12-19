// The shared failure envelope fixture
// (durable-workflow/.github conformance/failures/failure-envelope-v1.json):
// the portable fields of a wrapped application failure at every boundary
// that reports one, the typed errors timeouts and cancellations surface as,
// and the report a shutdown keeps once the outcome is selected.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ActivityFailure,
  ApplicationFailure,
  CancelledError,
  Client,
  decodePayload,
  defineActivity,
  defineWorkflow,
  encodePayload,
  failureReport,
  type HistoryEvent,
  implementActivity,
  type WorkflowDefinition,
  WorkflowClosedError,
  WorkflowRun,
  Worker,
} from '../../src/index.ts';
import { activityTask, FakeServer } from '../worker/fake-server.ts';
import { options } from '../workflow/support.ts';
import { conformanceFixture, goldenCase } from './support.ts';

interface Classified {
  exception_type: string;
  message: string;
  non_retryable: boolean;
  details_golden_case: string | null;
}

interface ApplicationCase {
  id: string;
  input: Classified & { wrappers: string[]; classified_wrappers?: Classified[] };
  expected: { exception_type: string; message: string; non_retryable: boolean; details: { codec: string; blob: string } | null };
}

interface RuntimeCase {
  id: string;
  history: { event_type: string; payload: Record<string, unknown> };
  expected: { outcome: 'cancelled' | 'timed_out'; timeout_kind: string | null };
}

interface Fixture {
  fixture_schema: string;
  application_cases: ApplicationCase[];
  runtime_cases: RuntimeCase[];
  shutdown_cases: Array<{ id: string; application_case: string; when: string; expected: string }>;
}

const fixture = conformanceFixture<Fixture>('failures/failure-envelope-v1.json');

function classified(layer: Classified, cause?: unknown): ApplicationFailure {
  return new ApplicationFailure(layer.message, {
    type: layer.exception_type,
    nonRetryable: layer.non_retryable,
    ...(layer.details_golden_case === null ? {} : { details: decodePayload(goldenCase(layer.details_golden_case).wire_base64) }),
    ...(cause === undefined ? {} : { cause }),
  });
}

/** The classified failure from `input`, inside its ordinary wrappers, inside its classified wrappers, each innermost first. */
function thrown(input: ApplicationCase['input']): Error {
  let error: Error = classified(input);
  for (const message of input.wrappers) {
    error = new Error(message, { cause: error });
  }
  for (const layer of input.classified_wrappers ?? []) {
    error = classified(layer, error);
  }
  return error;
}

function applicationCase(id: string): ApplicationCase {
  return fixture.application_cases.find((candidate) => candidate.id === id) as ApplicationCase;
}

/** The expected remote activity report: `failure.type`, `message`, `non_retryable` and, when present, `details`. */
function expectedReport(expected: ApplicationCase['expected']): Record<string, unknown> {
  return {
    type: expected.exception_type,
    message: expected.message,
    non_retryable: expected.non_retryable,
    ...(expected.details === null ? {} : { details: expected.details }),
  };
}

test('the vendored fixture is version 1', () => {
  assert.equal(fixture.fixture_schema, 'durable-workflow.failure-envelope-fixtures/v1');
  assert.equal(fixture.application_cases.length, 4);
  assert.equal(fixture.runtime_cases.length, 8);
  assert.equal(fixture.shutdown_cases.length, 1);
});

describe('application cases', () => {
  for (const testCase of fixture.application_cases) {
    test(`${testCase.id}: failureReport gives the innermost type, message and details, non-retryable if any layer is`, () => {
      const report = failureReport(thrown(testCase.input));
      assert.deepEqual({ ...report }, expectedReport(testCase.expected));
      if (testCase.expected.details !== null) {
        // The details frame byte for byte, as the golden case pins it.
        assert.equal(report.details?.blob, goldenCase(testCase.input.details_golden_case as string).wire_base64);
      }
    });

    test(`${testCase.id}: a workflow that throws it sends the same fields on fail_workflow`, async () => {
      const definition = defineWorkflow('conformance.failing', async () => {
        throw thrown(testCase.input);
      }) as WorkflowDefinition<readonly unknown[], unknown>;
      const run = new WorkflowRun(definition, options());
      try {
        const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
        assert.equal(result.outcome, 'failed');
        const [step] = result.steps;
        const command: Record<string, unknown> = step?.kind === 'command' ? step.command : {};
        assert.equal(command['type'], 'fail_workflow');
        assert.equal(command['exception_type'], testCase.expected.exception_type);
        assert.equal(command['message'], testCase.expected.message);
        assert.equal(command['non_retryable'], testCase.expected.non_retryable);
        // fail_workflow carries the details value; the worker encodes it like an activity's.
        assert.equal('details' in command ? encodePayload(command['details']) : null, testCase.expected.details?.blob ?? null);
      } finally {
        run.dispose();
      }
    });
  }

  test('a worker reports every case on POST /worker/activity-tasks/{id}/fail in the portable shape', async () => {
    const server = new FakeServer();
    const activities = fixture.application_cases.map((testCase, index) => {
      server.activityTasks.push(activityTask({ id: `a${index}`, type: `conformance.${testCase.id}` }));
      return implementActivity(defineActivity<[], never>(`conformance.${testCase.id}`), () => {
        throw thrown(testCase.input);
      });
    });
    const controller = new AbortController();
    const worker = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', workerId: 'worker-1', fetch: server.fetch, activities });
    const done = worker.run({ signal: controller.signal });
    try {
      for (const [index, testCase] of fixture.application_cases.entries()) {
        const [failure] = await server.until(`/activity-tasks/at-a${index}/fail`);
        assert.deepEqual(failure?.body['failure'], expectedReport(testCase.expected), testCase.id);
      }
    } finally {
      controller.abort();
      await done;
    }
  });
});

describe('runtime cases', () => {
  const charge = defineActivity<[], string>('conformance.charge');

  for (const testCase of fixture.runtime_cases.filter((candidate) => candidate.history.event_type.startsWith('Activity'))) {
    test(`${testCase.id}: ${testCase.history.event_type} surfaces to workflow code as a typed error`, async () => {
      let caught: unknown;
      const definition = defineWorkflow('conformance.charging', async (ctx) => {
        try {
          await ctx.activity(charge);
        } catch (error) {
          caught = error;
        }
        return null;
      }) as WorkflowDefinition<readonly unknown[], unknown>;
      const history: HistoryEvent[] = [
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: charge.name, activity_execution_id: 'activity-1' } },
        { sequence: 3, event_type: testCase.history.event_type, payload: { ...testCase.history.payload, sequence: 1, activity_type: charge.name, activity_execution_id: 'activity-1' } },
      ];
      const run = new WorkflowRun(definition, options());
      try {
        const result = await run.activate(history);
        assert.equal(result.outcome, 'completed', JSON.stringify(result));
      } finally {
        run.dispose();
      }
      if (testCase.expected.outcome === 'cancelled') {
        assert.ok(caught instanceof CancelledError, String(caught));
      } else {
        assert.ok(caught instanceof ActivityFailure, String(caught));
        assert.equal(caught.timeoutKind, testCase.expected.timeout_kind);
        assert.equal(caught.failureType, 'ActivityTimedOut');
        assert.equal(caught.activityType, charge.name);
      }
    });
  }

  for (const testCase of fixture.runtime_cases.filter((candidate) => candidate.history.event_type.startsWith('Workflow'))) {
    test(`${testCase.id}: a ${testCase.history.event_type} run makes handle.result() throw WorkflowClosedError`, async () => {
      // The run as Native describes it: a cancelled run is status cancelled;
      // a timed-out run is status failed with closed_reason timed_out and the
      // timeout kind as failure.reason (src/runtime/failure_describe.rs).
      const timedOut = testCase.history.event_type === 'WorkflowTimedOut';
      const kind = testCase.history.payload['timeout_kind'];
      const described = timedOut
        ? {
            status: 'failed',
            closed_reason: 'timed_out',
            failure: { message: 'Workflow run deadline expired.', reason: kind, failure_category: 'timeout', non_retryable: false },
          }
        : { status: 'cancelled', closed_reason: 'cancelled' };
      const fetch = async (): Promise<Response> =>
        new Response(JSON.stringify({ workflow_id: 'wf', run_id: 'run-1', workflow_type: 'conformance', is_terminal: true, ...described }), { status: 200 });
      const client = new Client({ endpoint: 'http://server', token: 'op', fetch });
      await assert.rejects(client.handle('wf').result(), (error: unknown) => {
        assert.ok(error instanceof WorkflowClosedError, String(error));
        assert.equal(error.closedReason, testCase.expected.outcome);
        assert.equal(error.timeoutKind, testCase.expected.timeout_kind);
        assert.equal(error.status, described.status);
        return true;
      });
    });
  }
});

describe('shutdown cases', () => {
  for (const shutdown of fixture.shutdown_cases) {
    const testCase = applicationCase(shutdown.application_case);
    const type = `conformance.${testCase.id}`;

    test(`${shutdown.id}: a shutdown while the selected failure is being reported leaves the report unchanged`, async () => {
      assert.equal(shutdown.when, 'after_outcome_selected_before_report_completes');
      const server = new FakeServer();
      server.activityTasks.push(activityTask({ id: 's', type }));
      const reports: Array<Record<string, unknown>> = [];
      let inFlight!: () => void;
      const reporting = new Promise<void>((resolve) => {
        inFlight = resolve;
      });
      let release!: () => void;
      const released = new Promise<void>((resolve) => {
        release = resolve;
      });
      const fetch = async (url: string, init: RequestInit): Promise<Response> => {
        if (new URL(url).pathname.endsWith('/activity-tasks/at-s/fail')) {
          reports.push(JSON.parse(String(init.body)) as Record<string, unknown>);
          inFlight();
          await released;
        }
        return server.fetch(url, init);
      };
      const controller = new AbortController();
      const worker = new Worker({
        endpoint: 'http://server',
        token: 'secret',
        taskQueue: 'q',
        workerId: 'worker-1',
        fetch,
        activityShutdownGraceMs: 20,
        activities: [
          implementActivity(defineActivity<[], never>(type), () => {
            throw thrown(testCase.input);
          }),
        ],
      });
      const done = worker.run({ signal: controller.signal });
      try {
        await reporting;
        controller.abort();
        // Past the grace period, the drain aborts every running activity.
        await new Promise((resolve) => setTimeout(resolve, 60));
        release();
        await done;
      } finally {
        controller.abort();
        release();
        await done;
      }
      assert.equal(reports.length, 1);
      assert.deepEqual(reports[0]?.['failure'], expectedReport(testCase.expected));
      assert.equal(server.calls('/deregister').length, 1);
    });

    test(`${shutdown.id}: a failure selected after the shutdown abort is reported as itself, not worker_lost`, async () => {
      const server = new FakeServer();
      server.activityTasks.push(activityTask({ id: 'a', type }));
      let started!: () => void;
      const running = new Promise<void>((resolve) => {
        started = resolve;
      });
      const controller = new AbortController();
      const worker = new Worker({
        endpoint: 'http://server',
        token: 'secret',
        taskQueue: 'q',
        workerId: 'worker-1',
        fetch: server.fetch,
        activityShutdownGraceMs: 10,
        activities: [
          implementActivity(defineActivity<[], never>(type), (ctx) => {
            started();
            return new Promise<never>((_resolve, reject) => {
              ctx.signal.addEventListener('abort', () => reject(thrown(testCase.input)));
            });
          }),
        ],
      });
      const done = worker.run({ signal: controller.signal });
      try {
        await running;
        controller.abort();
        await done;
      } finally {
        controller.abort();
        await done;
      }
      const [failure] = server.calls('/activity-tasks/at-a/fail');
      assert.deepEqual(failure?.body['failure'], expectedReport(testCase.expected));
    });
  }
});
