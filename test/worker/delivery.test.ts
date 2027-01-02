// What a worker does when a request about work it holds fails without an
// answer: a lost connection, an outage (429, 5xx) or a silent network. The
// scripted fake Server fails some requests and answers the next.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivityImplementation,
  ActivityOutcomesLostError,
  ActivityStopped,
  defineActivity,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  encodeArguments,
  fromEnvelope,
  implementActivity,
  Worker,
  type WorkerOptions,
  WorkflowRun,
  type WorkflowContext,
} from '../../src/index.ts';
import { History } from '../workflow/support.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

type Answer = { status: number; body: unknown } | undefined;

const charge = defineActivity<[], string>('test.charge');
const order = defineWorkflow('test.order', async (ctx) => ctx.activity(charge));

/** Loses the connection, as a `fetch` that rejects. */
function lost(): never {
  throw new TypeError('fetch failed');
}

const outage = (status = 503, body: unknown = {}): Answer => ({ status, body });

/** Answers requests ending with `suffix` with each step in turn, then as usual. */
function script(server: FakeServer, suffix: string, ...steps: Array<() => Answer>): void {
  server.handlers.set(suffix, () => steps.shift()?.());
}

interface Line {
  level: string;
  message: string;
  fields: Record<string, unknown>;
}

function worker(server: FakeServer, options: Partial<WorkerOptions> = {}): { subject: Worker; lines: Line[]; starts: () => number } {
  const lines: Line[] = [];
  let starts = 0;
  const log =
    (level: string) =>
    (message: string, fields: Record<string, unknown> = {}): void => {
      lines.push({ level, message, fields });
    };
  const activity: ActivityImplementation<[], string> = implementActivity(charge, async () => {
    starts++;
    return 'charged';
  });
  const subject = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    activities: [activity],
    logger: { warn: log('warn'), error: log('error') },
    ...options,
  });
  return { subject, lines, starts: () => starts };
}

async function running(subject: Worker, body: () => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

const settle = (ms = 100): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
const inMs = (ms: number): string => new Date(Date.now() + ms).toISOString();
const task = (extra: Record<string, unknown> = {}): Record<string, unknown> => ({ ...activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }), ...extra });
const startTask = (run: string, type: string): Record<string, unknown> => workflowTask({ run, type, arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] });

describe('An activity outcome', () => {
  const failures: Array<[string, () => Answer]> = [
    ['a lost connection', lost],
    ['a 503 without a body', () => outage()],
    ['a 503 with a reason that the worker does not know', () => outage(503, { reason: 'failure_codec_unavailable' })],
    ['a 429 from a proxy', () => outage(429)],
    ['a 500 with the generic reason', () => outage(500, { reason: 'server_error' })],
    ['a typed refusal that says retryable', () => outage(503, { reason: 'storage_pressure', retryable: true })],
  ];
  for (const [name, fail] of failures) {
    test(`is sent again after ${name}, without running the activity again`, async () => {
      const server = new FakeServer();
      script(server, '/at-x/complete', fail, fail);
      server.activityTasks.push(task());
      const { subject, lines, starts } = worker(server);
      await running(subject, async () => {
        await server.until('/at-x/complete', 3);
        await settle();
      });
      const sent = server.calls('/at-x/complete');
      assert.equal(sent.length, 3);
      assert.deepEqual(sent[2]?.body, sent[0]?.body);
      assert.equal(fromEnvelope(sent[2]?.body['result']), 'charged');
      assert.equal(starts(), 1);
      assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    });
  }

  test('that is a failure is sent again too', async () => {
    const server = new FakeServer();
    script(server, '/at-x/fail', lost);
    server.activityTasks.push(task());
    const { subject } = worker(server, { activities: [implementActivity(charge, async () => Promise.reject(new Error('declined')))] });
    await running(subject, async () => {
      await server.until('/at-x/fail', 2);
    });
    const [first, second] = server.calls('/at-x/fail');
    assert.deepEqual(second?.body, first?.body);
  });

  test('is not sent again after a refusal', async () => {
    for (const refusal of [outage(422, { reason: 'invalid_result' }), outage(500, { reason: 'some_rule' }), outage(503, { reason: 'some_rule', retryable: false })]) {
      const server = new FakeServer();
      script(server, '/at-x/complete', () => refusal);
      server.activityTasks.push(task());
      const { subject, lines } = worker(server);
      await running(subject, async () => {
        await server.until('/at-x/complete');
        await settle(400);
      });
      assert.equal(server.calls('/at-x/complete').length, 1);
      assert.equal(lines.filter(({ level }) => level === 'error').length, 1);
    }
  });

  const recorded = {
    task_id: 'at-x',
    activity_attempt_id: 'aa-x',
    lease_owner: 'worker-1',
    recorded: false,
    reason: 'stale_attempt',
    activity_status: 'completed',
    attempt_status: 'completed',
    task_status: 'completed',
  };

  test('that the Server recorded before its answer was lost counts as delivered', async () => {
    const server = new FakeServer();
    script(server, '/at-x/complete', lost, () => ({ status: 409, body: recorded }));
    server.activityTasks.push(task());
    const { subject, lines } = worker(server);
    await running(subject, async () => {
      await server.until('/at-x/complete', 2);
      await settle();
    });
    assert.deepEqual(
      lines.map(({ message }) => message),
      ['could not complete activity task; trying again while the claim lasts'],
    );
  });

  test('that is a failure and is refused when repeated says that its outcome is unknown, as Native does not name it', async () => {
    const server = new FakeServer();
    const refusal = { task_id: 'at-x', activity_attempt_id: 'aa-x', outcome: 'failed', recorded: false, reason: 'stale_attempt' };
    script(server, '/at-x/fail', lost, () => ({ status: 409, body: refusal }));
    server.activityTasks.push(task());
    const { subject, lines } = worker(server, { activities: [implementActivity(charge, async () => Promise.reject(new Error('declined')))] });
    await running(subject, async () => {
      await server.until('/at-x/fail', 2);
      await settle();
    });
    assert.deepEqual(
      lines.map(({ message }) => message),
      [
        'activity attempt failed',
        'could not fail activity task; trying again while the claim lasts',
        'the attempt was already closed when its failure was sent again; the Server does not say whether it recorded the first copy',
      ],
    );
  });

  test('that the Server closed another way is reported as refused', async () => {
    const others = [
      { task_id: 'at-y' },
      { activity_attempt_id: 'aa-y' },
      { lease_owner: 'worker-2' },
      { activity_status: 'pending' },
      { attempt_status: 'expired' },
      { reason: 'activity_cancelled' },
    ].map((other) => [lost, () => ({ status: 409, body: { ...recorded, ...other } })]);
    // The last case is a first report that is refused, not a repeat.
    for (const steps of [...others, [() => ({ status: 409, body: recorded })]]) {
      const server = new FakeServer();
      script(server, '/at-x/complete', ...steps);
      server.activityTasks.push(task());
      const { subject, lines } = worker(server);
      await running(subject, async () => {
        await server.until('/at-x/complete', steps.length);
        await settle();
      });
      assert.equal(lines.at(-1)?.message, 'activity complete was refused');
    }
  });

  test('is given up when the lease ends, by the time between two times of the Server', async () => {
    const server = new FakeServer();
    server.handlers.set('/at-x/complete', lost);
    // The Server's clock is a day behind this one.
    const day = 86_400_000;
    let offered = false;
    server.handlers.set('/worker/activity-tasks/poll', () => {
      const first = !offered;
      offered = true;
      return first ? { status: 200, body: { task: task({ lease_expires_at: inMs(1_500 - day) }), server_time: inMs(-day) } } : undefined;
    });
    const { subject, lines } = worker(server);
    const startedAt = performance.now();
    await running(subject, async () => {
      while (!lines.some(({ level }) => level === 'error')) {
        assert.ok(performance.now() - startedAt < 4_000, 'it gives up when the lease ends');
        await settle(20);
      }
    });
    assert.ok(server.calls('/at-x/complete').length > 1);
    const given = lines.find(({ level }) => level === 'error');
    assert.match(given?.message ?? '', /could not be delivered while the claim lasted, so its outcome is lost/);
    assert.equal(given?.fields['activityType'], 'test.charge');
  });

  for (const [name, answer] of [
    ['refuses connections', lost],
    ['never answers', undefined],
  ] as const) {
    test(`does not keep a stopping worker when the Server ${name}`, { timeout: 15_000 }, async () => {
      const server = new FakeServer();
      if (answer !== undefined) {
        server.handlers.set('/at-x/complete', answer);
      }
      const fetch = (url: string, init: RequestInit): Promise<Response> =>
        answer === undefined && url.endsWith('/at-x/complete')
          ? new Promise((_resolve, reject) => {
              void server.fetch(url, init);
              init.signal?.addEventListener('abort', () => {
                reject(new DOMException('aborted', 'AbortError'));
              });
            })
          : server.fetch(url, init);
      server.activityTasks.push(task());
      const { subject, lines } = worker(server, { fetch, activityShutdownGraceMs: 0 });
      const controller = new AbortController();
      const done = subject.run({ signal: controller.signal });
      await server.until('/at-x/complete');
      const stoppedAt = performance.now();
      controller.abort();
      await assert.rejects(done, ActivityOutcomesLostError);
      const took = performance.now() - stoppedAt;
      assert.ok(took > 4_000 && took < 7_000, `it stopped after ${Math.round(took)} ms`);
      assert.match(lines.at(-1)?.message ?? '', /could not be delivered/);
      assert.equal(server.calls('/deregister').length, 1);
    });
  }

  test('is delivered before the worker replaces a lost registration', async () => {
    const server = new FakeServer();
    let down = true;
    server.handlers.set('/at-x/complete', () => (down ? outage() : undefined));
    script(server, '/worker/heartbeat', () => {
      server.token = 'b'.repeat(32);
      return { status: 409, body: { reason: 'worker_registration_superseded' } };
    });
    server.activityTasks.push(task());
    const { subject } = worker(server);
    await running(subject, async () => {
      await server.until('/worker/heartbeat', 1, 5000);
      await settle(200);
      assert.equal(server.calls('/worker/register').length, 1);
      down = false;
      await server.until('/worker/register', 2, 10_000);
    });
    const paths = server.received.map(({ path }) => path);
    assert.ok(paths.lastIndexOf('/worker/register') > paths.lastIndexOf('/worker/activity-tasks/at-x/complete'));
    assert.ok(server.calls('/at-x/complete').every(({ body }) => body['registration_token'] === 'a'.repeat(32)));
  });
});

describe('A poll that waited longer than the lease lasts', () => {
  for (const kind of ['workflow', 'activity'] as const) {
    test(`leaves the whole lease for repeating a lost ${kind} completion`, async () => {
      const server = new FakeServer();
      const leased: Record<string, unknown> = kind === 'workflow' ? startTask('r1', 'test.order') : task();
      const poll = `/worker/${kind}-tasks/poll`;
      let offered = false;
      server.handlers.set(poll, () => {
        if (offered) {
          return undefined;
        }
        offered = true;
        return { status: 200, body: { task: { ...leased, lease_expires_at: inMs(1_000) }, server_time: inMs(0) } };
      });
      script(server, `/${String(leased['task_id'])}/complete`, lost, lost);
      const { subject, lines } = worker(server, {
        workflows: [order],
        // The Server has nothing to hand out for longer than the lease lasts.
        fetch: async (input, init) => {
          if (String(input).endsWith(poll) && !offered) {
            await settle(1_200);
          }
          return server.fetch(input, init);
        },
      });
      await running(subject, async () => {
        await server.until(`/${String(leased['task_id'])}/complete`, 3);
        await settle();
      });
      assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    });
  }
});

describe('A workflow task', () => {
  test('sends the same completion again, and takes `already_completed` for an answer', async () => {
    const server = new FakeServer();
    script(server, '/complete', lost, () => outage(), () => ({ status: 200, body: { outcome: 'completed', recorded: false, reason: 'already_completed', run_status: 'waiting' } }));
    server.workflowTasks.push(startTask('r1', 'test.order'));
    const { subject, lines } = worker(server, { workflows: [order] });
    await running(subject, async () => {
      await server.until('/complete', 3);
      await settle();
    });
    const sent = server.calls('/complete');
    assert.equal(sent.length, 3);
    assert.deepEqual(sent[2]?.body, sent[0]?.body);
    assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    assert.equal(server.calls('/fail').length, 0);
  });

  test('sends its failure again, and ends when the first copy had released the claim', async () => {
    const server = new FakeServer();
    script(server, '/fail', lost, () => ({ status: 409, body: { reason: 'task_not_leased' } }));
    server.workflowTasks.push(startTask('r1', 'test.unknown'));
    const { subject, lines } = worker(server, { workflows: [order] });
    await running(subject, async () => {
      await server.until('/fail', 2);
      await settle();
    });
    assert.equal(lines.filter(({ level }) => level === 'error').length, 0);
  });

  const refusals: Array<[string, Answer]> = [
    ['a wait that a cancelled run may not start', outage(422, { reason: 'validation_failed', message: 'the run is being cancelled' })],
    ['a command it does not accept', outage(400, { reason: 'invalid_command' })],
    ['a rule that conflicts', outage(409, { reason: 'some_conflict' })],
    ['a reason that would block the run', outage(422, { reason: 'unsupported_payload_codec' })],
    ['a 503 that is final', outage(503, { reason: 'some_rule', retryable: false })],
    ['a 500 with a reason of its own', outage(500, { reason: 'some_rule' })],
  ];
  for (const [name, refusal] of refusals) {
    test(`is reported as failed when the Server refuses its completion: ${name}`, async () => {
      const server = new FakeServer();
      script(server, '/complete', () => refusal);
      server.workflowTasks.push(startTask('r1', 'test.order'));
      const { subject, lines } = worker(server, { workflows: [order] });
      await running(subject, async () => {
        await server.until('/fail');
        await settle();
      });
      assert.equal(server.calls('/complete').length, 1);
      const [report, ...more] = server.calls('/fail');
      assert.equal(more.length, 0);
      const failure = report?.body['failure'] as Record<string, unknown>;
      assert.equal(failure['type'], 'WorkflowTaskCompletionRefused');
      // The Server blocks a run for some reasons, so this one is the worker's own.
      assert.equal(failure['reason'], 'workflow_task_completion_refused');
      assert.match(failure['message'] as string, new RegExp(String((refusal as { body: Record<string, unknown> }).body['reason'])));
      assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    });
  }

  for (const reason of ['task_not_leased', 'lease_expired', 'lease_owner_mismatch', 'workflow_task_attempt_mismatch', 'conflicting_completion', 'run_closed', 'stale_worker_registration', 'lease_credential_mismatch']) {
    test(`that is no longer this worker's is not reported: ${reason}`, async () => {
      const server = new FakeServer();
      script(server, '/complete', () => outage(409, { reason }));
      server.workflowTasks.push(startTask('r1', 'test.order'));
      const { subject, lines } = worker(server, { workflows: [order] });
      await running(subject, async () => {
        await server.until('/complete');
        await settle();
      });
      assert.equal(server.calls('/fail').length, 0);
      assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    });
  }

  test('that the Server took back and offers again is neither reported nor logged as an error', async () => {
    const server = new FakeServer();
    script(server, '/complete', () => outage(409, { reason: 'task_not_leased', task_status: 'ready', workflow_task_attempt: 1, refused_reason: 'cancellation_requested' }));
    server.workflowTasks.push(startTask('r1', 'test.order'));
    const { subject, lines } = worker(server, { workflows: [order] });
    await running(subject, async () => {
      await server.until('/complete');
      await settle();
    });
    assert.equal(server.calls('/fail').length, 0);
    assert.deepEqual(lines, []);
  });

  test('whose completion and report are both refused is logged with the first refusal', async () => {
    const server = new FakeServer();
    script(server, '/complete', () => outage(422, { reason: 'first' }));
    script(server, '/fail', () => outage(409, { reason: 'second' }));
    server.workflowTasks.push(startTask('r1', 'test.order'));
    const { subject, lines } = worker(server, { workflows: [order] });
    await running(subject, async () => {
      await server.until('/fail');
      await settle();
    });
    const errors = lines.filter(({ level }) => level === 'error');
    assert.equal(errors.length, 1);
    assert.match(JSON.stringify(errors[0]), /first/);
  });

  test('reads a history page again', async () => {
    const server = new FakeServer();
    script(server, '/history', lost, () => ({ status: 200, body: { history_events: [], next_history_page_token: null } }));
    server.workflowTasks.push({ ...startTask('r1', 'test.order'), next_history_page_token: 'p2' });
    const { subject } = worker(server, { workflows: [order] });
    await running(subject, async () => {
      const [complete] = await server.until('/complete');
      assert.equal((complete?.body['commands'] as unknown[]).length, 1);
    });
    assert.equal(server.calls('/history').length, 2);
  });

  test('keeps a local activity running while a lease renewal fails and the lease lasts', async () => {
    const server = new FakeServer();
    server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
    server.handlers.set('/wt-r1-1/heartbeat', lost);
    server.workflowTasks.push({ ...startTask('r1', 'test.local'), lease_expires_at: inMs(60_000) });
    let starts = 0;
    let aborted = false;
    const slow = implementActivity(charge, async (ctx) => {
      starts++;
      await settle(2_500);
      aborted = ctx.signal.aborted;
      return 'charged';
    });
    const { subject } = worker(server, { workflows: [defineWorkflow('test.local', async (ctx) => ctx.localActivity(charge))], activities: [slow] });
    await running(subject, async () => {
      await server.until('/wt-r1-1/complete', 1, 6_000);
    });
    assert.ok(server.calls('/wt-r1-1/heartbeat').length >= 2);
    assert.deepEqual([starts, aborted], [1, false]);
  });
});

describe('A local activity', () => {
  const local = defineWorkflow('test.local', async (ctx) => ctx.localActivity(charge));

  /** Runs a local activity of `ms` milliseconds under a lease of `leaseMs`, and returns how often it started and whether it was told to stop. */
  async function lasting(ms: number, leaseMs: number, prepare: (server: FakeServer) => void, completions = 1) {
    const server = new FakeServer();
    server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
    prepare(server);
    server.workflowTasks.push({ ...startTask('r1', 'test.local'), lease_expires_at: inMs(leaseMs) });
    const seen = { starts: 0, stopped: false };
    const slow = implementActivity(charge, async (ctx) => {
      seen.starts++;
      await settle(ms);
      seen.stopped = ctx.signal.aborted;
      return 'charged';
    });
    const { subject } = worker(server, { workflows: [local], activities: [slow] });
    await running(subject, async () => {
      await server.until('/complete', completions, 12_000);
      await settle();
    });
    return { server, seen };
  }

  for (const [name, answer] of [
    ['answers 503', () => outage()],
    ['answers 503 with a reason that the worker does not know', () => outage(503, { reason: 'some_reason' })],
    ['gives no answer', lost],
  ] as Array<[string, () => Answer]>) {
    test(`goes on until its lease is over when the Server ${name}`, async () => {
      const { server, seen } = await lasting(2_500, 5_000, (fake) => fake.handlers.set('/heartbeat', answer));
      assert.ok(server.calls('/heartbeat').length >= 2);
      assert.deepEqual(seen, { starts: 1, stopped: false });
    });
  }

  test('has its result repeated until the renewed lease is over, not the first one', async () => {
    const { server, seen } = await lasting(
      1_500,
      2_500,
      // Only a renewal brings the lease past the outage.
      (fake) => {
        const over = Date.now() + 5_000;
        fake.handlers.set('/heartbeat', () => ({ status: 200, body: { renewed: true, lease_expires_at: inMs(60_000), server_time: inMs(0) } }));
        fake.handlers.set('/complete', () => (Date.now() < over ? outage(503, { reason: 'local_activity_codec_unavailable' }) : undefined));
      },
      5,
    );
    assert.ok(server.calls('/heartbeat').length >= 1);
    const sent = server.received.filter(({ path }) => path.endsWith('/complete'));
    assert.deepEqual(sent.at(-1)?.body, sent[0]?.body);
    assert.deepEqual([seen, server.calls('/fail').length], [{ starts: 1, stopped: false }, 0]);
  });
});

describe('A local activity that blocks the event loop for longer than the lease', () => {
  for (const [name, result, outcome] of [
    ['result', () => 'charged', 'completed'],
    [
      'failure',
      () => {
        throw new Error('declined');
      },
      'failed',
    ],
  ] as Array<[string, () => string, string]>) {
    test(`runs once, and the next task of the run records its ${name}`, async () => {
      const server = new FakeServer();
      server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
      const first = startTask('r1', 'test.local');
      let over = false;
      server.handlers.set('/wt-r1-1/heartbeat', () => (over ? outage(409, { reason: 'lease_expired' }) : { status: 200, body: { renewed: true, lease_expires_at: inMs(300) } }));
      server.handlers.set('/wt-r1-1/complete', () => outage(409, { reason: 'lease_expired' }));
      server.workflowTasks.push({ ...first, lease_expires_at: inMs(300) });
      let starts = 0;
      const blocking = implementActivity(charge, async () => {
        starts++;
        // The Server offers the task again while the loop is blocked.
        server.workflowTasks.push({ ...first, task_id: 'wt-r1-again', workflow_task_attempt: 2, lease_expires_at: inMs(60_000) });
        server.wake();
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 500);
        over = true;
        return result();
      });
      const flow = defineWorkflow('test.local', async (ctx) => ctx.localActivity(charge).catch(() => 'caught'));
      const { subject, lines } = worker(server, { workflows: [flow], activities: [blocking] });
      await running(subject, async () => {
        await server.until('/wt-r1-again/complete');
        await settle();
      });
      const [sent] = server.calls('/wt-r1-again/complete');
      const [recorded] = sent?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual([starts, recorded?.['type'], recorded?.['outcome']], [1, 'record_local_activity', outcome]);
      assert.equal(server.calls('/fail').length, 0);
      assert.ok(lines.some(({ level, message, fields }) => level === 'warn' && message.includes('blocks the event loop') && fields['activityType'] === 'test.charge'));
    });
  }
});

describe('A request that a workflow task needs before it goes on', () => {
  const opened = (id: string) => ({ status: 200, body: { opened: true, scope_id: id, sequence: 2 } });
  const cases: Record<string, { path: string; answer: Answer; events?: Array<[string, Record<string, unknown>]>; withoutLocal?: boolean; sends?: Record<string, unknown>; run: (ctx: WorkflowContext) => Promise<unknown> }> = {
    'the checkpoint before a scope': {
      path: '/cancellation-scopes/checkpoint',
      answer: { status: 200, body: { checkpointed: true, next_sequence: 2 } },
      run: async (ctx) => ctx.cancellationScope(async () => 'done'),
    },
    'the opening of a scope': { path: '/cancellation-scopes/open', answer: opened('s1'), run: async (ctx) => ctx.cancellationScope(async () => 'done') },
    "the delivery of the run's cancellation": {
      path: '/deliver-cancellation',
      answer: { status: 200, body: { delivered: true } },
      // The local activity would go to the Server first, and the delivery would be the next task's.
      withoutLocal: true,
      events: [['CooperativeCancellationRequested', { workflow_command_id: 'c1', reason: 'stop' }]],
      run: async (ctx) => ctx.sleep(600),
    },
    "the preparation of a scope's delivery": {
      path: '/cancellation-scopes/prepare',
      answer: { status: 200, body: { prepared: true, delivered: false } },
      withoutLocal: true,
      events: [
        ['CancellationScopeOpened', { scope_id: 's1', parent_scope_id: 'root', sequence: 1 }],
        ['CancellationScopeRequested', { scope_id: 's1', parent_scope_id: 'root', request_id: 'c1', reason: 'stop' }],
      ],
      sends: { accepts_cleanup_ends_at: true },
      run: async (ctx) => ctx.cancellationScope(async (scope) => scope.sleep(600)).catch(() => 'stopped'),
    },
    "the delivery of a scope's cancellation": {
      path: '/cancellation-scopes/deliver',
      answer: { status: 200, body: { prepared: true, delivered: true } },
      withoutLocal: true,
      events: [
        ['CancellationScopeOpened', { scope_id: 's1', parent_scope_id: 'root', sequence: 1 }],
        ['CancellationScopeRequested', { scope_id: 's1', parent_scope_id: 'root', request_id: 'c1', reason: 'stop' }],
      ],
      sends: { accepts_cleanup_ends_at: true },
      run: async (ctx) => ctx.cancellationScope(async (scope) => scope.sleep(600)).catch(() => 'stopped'),
    },
  };
  for (const [name, { path, answer, events = [], withoutLocal = false, sends = {}, run }] of Object.entries(cases)) {
    test(`${name}: is sent again after a 503 and a lost connection${withoutLocal ? '' : ', and the local activity before it runs once'}`, async () => {
      const server = new FakeServer();
      server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
      for (const other of Object.values(cases)) {
        server.handlers.set(other.path, () => other.answer);
      }
      script(server, path, () => outage(), lost, () => answer);
      // After a delivery the worker goes on from what history has then.
      server.handlers.set('/history', () => {
        const all: Array<[string, Record<string, unknown>]> = [['WorkflowStarted', {}], ...events];
        const [run] = server.calls('/deliver-cancellation');
        const [scope] = server.calls('/cancellation-scopes/deliver');
        if (run !== undefined) {
          all.push(['CooperativeCancellationDelivered', { ...run.body, workflow_command_id: 'c1' }]);
        } else if (scope !== undefined) {
          all.push(['CancellationScopeDeliveryPrepared', scope.body], ['CancellationScopeDelivered', scope.body]);
        }
        return { status: 200, body: { history_events: all.map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload })), next_history_page_token: null } };
      });
      const flow = defineWorkflow('test.local', async (ctx) => {
        if (!withoutLocal) {
          await ctx.localActivity(charge);
        }
        return run(ctx);
      });
      server.workflowTasks.push({ ...workflowTask({ run: 'r1', type: 'test.local', arguments: encodeArguments([]), events: [['WorkflowStarted', {}], ...events] }), lease_expires_at: inMs(60_000) });
      const { subject, lines, starts } = worker(server, { workflows: [flow] });
      await running(subject, async () => {
        await server.until('/complete', 1, 6_000);
      });
      const sent = server.calls(path);
      assert.equal(sent.length, 3);
      assert.deepEqual(sent[2]?.body, sent[0]?.body);
      assert.deepEqual({ ...sent[0]?.body, ...sends }, sent[0]?.body);
      assert.deepEqual([starts(), server.calls('/fail').length], [withoutLocal ? 0 : 1, 0]);
      assert.deepEqual(lines.map(({ level }) => level), ['warn']);
    });
  }
});

test('A workflow that ends behind a scope for the next task ends with that task, not before', async () => {
  const flow = defineWorkflow('test.last-scope', async (ctx) => {
    const first = await ctx.cancellationScope(async (scope) => scope);
    first.cancel('not needed any more');
    ctx.cancellationScope(async () => 'empty').ignore();
    return 'done';
  });
  const opened = (id: string, sequence: number): [string, Record<string, unknown>] => ['CancellationScopeOpened', { scope_id: id, parent_scope_id: 'root', shield_parent: false, sequence }];
  const started = { run: 'r1', type: 'test.last-scope', arguments: encodeArguments([]) };
  const events: Array<[string, Record<string, unknown>]> = [['WorkflowStarted', {}], opened('s1', 1)];
  const requested: Array<[string, Record<string, unknown>]> = [
    ['CancellationScopeRequested', { scope_id: 's1', parent_scope_id: 'root', request_id: 'c1', reason: 'not needed any more' }],
    ['ScopeCancellationRequested', { scope_id: 's1', sequence: 2 }],
  ];
  const server = new FakeServer();
  server.handlers.set('/cancellation-scopes/open', () => ({ status: 200, body: { opened: true, scope_id: 's2', sequence: 3 } }));
  server.workflowTasks.push(workflowTask({ ...started, events }));
  const { subject } = worker(server, { workflows: [flow] });
  const commands = (index: number): unknown => (server.calls('/complete')[index]?.body['commands'] as Array<Record<string, unknown>>).map(({ type }) => type);
  await running(subject, async () => {
    await server.until('/complete');
    server.workflowTasks.push({ ...workflowTask({ ...started, events: [...events, ...requested] }), task_id: 'wt-r1-next' });
    server.wake();
    await server.until('/complete', 2);
  });
  assert.deepEqual(commands(0), ['request_scope_cancellation']);
  assert.equal(server.calls('/cancellation-scopes/open').length, 1);
  assert.deepEqual(commands(1), ['complete_workflow']);
  assert.equal(server.calls('/fail').length, 0);
});

describe('An update validation', () => {
  test('whose approval cannot be sent is not rejected instead', async () => {
    const spend = defineUpdate<[], null>('test.spend');
    const wallet = defineWorkflow(
      'test.wallet',
      async (ctx) => {
        ctx.setUpdateHandler(spend, () => null, { validator: () => undefined });
        await ctx.activity(charge);
      },
      { updates: [spend], updateValidators: [spend] },
    );
    const server = new FakeServer();
    script(server, '/v-1/approve', lost, () => outage());
    server.validationTasks.push({
      task_kind: 'update_validation',
      update_validation_task_id: 'v-1',
      update_id: 'v-1',
      update_validation_attempt: 1,
      workflow_type: 'test.wallet',
      update_name: 'test.spend',
      update_arguments: encodeArguments([]),
      workflow_arguments: encodeArguments([]),
      lease_owner: 'worker-1',
      history_events: [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }],
    });
    const { subject } = worker(server, { workflows: [wallet], activities: [] });
    await running(subject, async () => {
      await server.until('/v-1/approve', 3);
      await settle();
    });
    assert.equal(server.calls('/v-1/reject').length, 0);
  });
});

describe('A poll', () => {
  test('keeps its request ID while it is repeated, and takes another after an answer', async () => {
    const server = new FakeServer();
    script(server, '/worker/activity-tasks/poll', lost, () => outage());
    const { subject } = worker(server);
    await running(subject, async () => {
      await server.until('/worker/activity-tasks/poll', 5);
    });
    const ids = server.calls('/worker/activity-tasks/poll').map(({ body }) => body['poll_request_id']);
    assert.match(String(ids[0]), /^ts-poll-[0-9a-f-]{36}$/);
    assert.deepEqual([ids[1], ids[2]], [ids[0], ids[0]]);
    assert.equal(new Set(ids.slice(2)).size, ids.length - 2);
  });

  test('takes another request ID after a refusal, and under another registration', async () => {
    const server = new FakeServer();
    script(server, '/worker/activity-tasks/poll', () => outage(409, { reason: 'some_conflict' }));
    const { subject } = worker(server);
    await running(subject, async () => {
      await server.until('/worker/activity-tasks/poll', 2);
    });
    const [first, second] = server.calls('/worker/activity-tasks/poll').map(({ body }) => body['poll_request_id']);
    assert.notEqual(first, second);
  });

  for (const [name, options, limit, warnings] of [
    ['is repeated without a warning when the Server chose the wait', {}, 75_000, 0],
    ['is repeated with a warning when the worker chose the wait', { pollTimeoutSeconds: 20 }, 35_000, 1],
  ] as const) {
    test(`that gets no answer in time ${name}`, async (t) => {
      const server = new FakeServer();
      const realTimeout = globalThis.setTimeout;
      const realNow = performance.now.bind(performance);
      let passed = 0;
      t.mock.method(performance, 'now', () => realNow() + passed);
      t.mock.method(globalThis, 'setTimeout', ((callback: () => void, ms: number) =>
        ms === limit
          ? realTimeout(() => {
              passed += limit;
              callback();
            }, 20)
          : realTimeout(callback, ms)) as typeof setTimeout);
      let silent = 1;
      const sent: unknown[] = [];
      const { subject, lines } = worker(server, {
        ...options,
        fetch: async (input, init) => {
          if (String(input).endsWith('/worker/activity-tasks/poll')) {
            sent.push(JSON.parse(String(init?.body)).poll_request_id);
            if (silent-- > 0) {
              return await new Promise<never>((_, reject) => {
                init?.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')), { once: true });
              });
            }
          }
          return await server.fetch(input, init);
        },
      });
      await running(subject, async () => {
        await server.until('/worker/activity-tasks/poll', 1);
      });
      assert.equal(sent[1], sent[0]);
      assert.equal(lines.filter((line) => line.message === 'activity poll failed').length, warnings, JSON.stringify(lines));
    });
  }
});

describe('An activity that was cancelled before its worker noticed', () => {
  const refused = (extra: Record<string, unknown> = {}): Answer => ({ status: 409, body: { reason: 'stale_attempt', ...extra } });
  const receipt = (state: string): Answer => ({ status: 200, body: { cancel_requested: true, cancellation_acknowledgement: { request_id: 'req-1', callback_state: state } } });
  const fails = { activities: [implementActivity(charge, async () => Promise.reject(new Error('declined')))] };

  test('reports that its function stopped after its result or its failure was refused', async () => {
    for (const [suffix, options] of [['/at-x/complete', {}], ['/at-x/fail', fails]] as const) {
      const server = new FakeServer();
      script(server, suffix, () => refused({ activity_status: 'cancelled' }));
      script(server, '/at-x/status', () => receipt('unknown'));
      server.activityTasks.push(task());
      const { subject, starts } = worker(server, options);
      await running(subject, async () => {
        const [stopped] = await server.until('/at-x/acknowledge-cancellation');
        assert.equal(stopped?.body['request_id'], 'req-1');
        assert.equal(stopped?.body['activity_attempt_id'], server.calls(suffix)[0]?.body['activity_attempt_id']);
        await settle();
      });
      assert.equal(server.calls(suffix).length, 1);
      assert.equal(server.calls('/at-x/acknowledge-cancellation').length, 1);
      assert.ok(starts() <= 1);
    }
  });

  test('reports it too if the refusal comes for a failure that was sent again', async () => {
    const server = new FakeServer();
    script(server, '/at-x/fail', lost, () => refused());
    script(server, '/at-x/status', () => receipt('unknown'));
    server.activityTasks.push(task());
    await running(worker(server, fails).subject, async () => {
      await server.until('/at-x/acknowledge-cancellation');
    });
  });

  test('reports it again after a lost connection', async () => {
    const server = new FakeServer();
    script(server, '/at-x/complete', () => refused());
    script(server, '/at-x/status', lost, () => receipt('unknown'));
    script(server, '/at-x/acknowledge-cancellation', lost, () => outage(), () => ({ status: 200, body: { acknowledged: true } }));
    server.activityTasks.push(task());
    await running(worker(server).subject, async () => {
      await server.until('/at-x/acknowledge-cancellation', 3);
      await settle();
    });
    assert.equal(server.calls('/at-x/status').length, 2);
    assert.equal(server.calls('/at-x/acknowledge-cancellation').length, 3);
  });

  test('reports nothing if the Server no longer waits for it', async () => {
    for (const answer of [receipt('stopped'), { status: 200, body: { cancellation_acknowledgement: null } }]) {
      const server = new FakeServer();
      script(server, '/at-x/complete', () => refused());
      script(server, '/at-x/status', () => answer);
      server.activityTasks.push(task());
      await running(worker(server).subject, async () => {
        await server.until('/at-x/status');
        await settle();
      });
      assert.equal(server.calls('/at-x/acknowledge-cancellation').length, 0);
    }
  });
});

describe('An activity while the Server gives no answer', () => {
  const fine = { status: 200, body: { can_continue: true, cancel_requested: false } };
  /** Beats until its signal aborts or `beats` heartbeats are over. */
  const beating = (beats: number, seen: { reason?: unknown } = {}): ActivityImplementation<[], string> =>
    implementActivity(charge, async (ctx) => {
      for (let beat = 0; beat < beats && !ctx.signal.aborted; beat++) {
        await ctx.heartbeat();
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      seen.reason = ctx.signal.reason;
      return 'charged';
    });

  /** Sends the details 1 and then, `later` ms afterwards, 2. Returns when the Server has got the result. */
  const twice = async (server: FakeServer, later: number, limit?: number, options: Partial<WorkerOptions> = {}): Promise<unknown[]> => {
    server.activityTasks.push({ ...task(), ...(limit === undefined ? {} : { retry_policy: { heartbeat_timeout: limit } }) });
    const implementation = implementActivity(charge, async (ctx) => {
      await ctx.heartbeat({ details: { at: 1 } });
      await new Promise((resolve) => setTimeout(resolve, later));
      await ctx.heartbeat({ details: { at: 2 } });
      return 'charged';
    });
    await running(worker(server, { activities: [implementation], ...options }).subject, async () => {
      await server.until('/at-x/complete');
      await new Promise((resolve) => setTimeout(resolve, 60));
    });
    return server.calls('/at-x/heartbeat').map(({ body }) => (body['details'] as { at: number }).at);
  };

  test('sends the newest heartbeat again until it has an answer', async (t) => {
    t.mock.method(Math, 'random', () => 0.1);
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', lost, () => outage(), () => fine, () => fine);
    assert.deepEqual(await twice(server, 300), [1, 1, 1, 2]);
  });

  test('sends no old heartbeat after a newer one, and none after the result', async (t) => {
    t.mock.method(Math, 'random', () => 0.1);
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', lost, () => fine, lost, lost, lost);
    assert.deepEqual(await twice(server, 0), [1, 2]);
    const late = new FakeServer();
    script(late, '/at-x/heartbeat', () => fine, lost, () => fine);
    assert.deepEqual(await twice(late, 0), [1, 2]);
  });

  test('a repeated heartbeat still tells the activity that it was cancelled', async (t) => {
    t.mock.method(Math, 'random', () => 0.1);
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', lost, () => ({ status: 200, body: { can_continue: false, cancel_requested: true } }));
    server.activityTasks.push(task());
    const seen: { reason?: unknown } = {};
    const waiting = implementActivity(charge, async (ctx) => {
      await ctx.heartbeat();
      await new Promise((resolve) => ctx.signal.addEventListener('abort', resolve, { once: true }));
      seen.reason = ctx.signal.reason;
      return 'charged';
    });
    await running(worker(server, { activities: [waiting] }).subject, async () => {
      while (seen.reason === undefined) {
        await settle();
      }
    });
    assert.ok(seen.reason instanceof ActivityStopped && seen.reason.reason === 'cancelled', String(seen.reason));
  });

  test('a heartbeat without an answer waits no longer than half of its time limit', async () => {
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', () => fine, () => fine);
    const sent: number[] = [];
    const fetch = async (url: string, init: RequestInit): Promise<Response> => {
      if (url.endsWith('/heartbeat') && url.includes('at-x') && sent.push(performance.now()) === 1) {
        return await new Promise<never>((_resolve, reject) => init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError'))));
      }
      return await server.fetch(url, init);
    };
    assert.deepEqual(await twice(server, 400, 2, { fetch }), [1, 2]);
    const waited = (sent[1] ?? 0) - (sent[0] ?? 0);
    assert.ok(waited > 990 && waited < 1_350, `${waited} ms`);
  });

  test('goes on through lost heartbeats, and says so once per outage', async (t) => {
    // Nothing is sent again within the 5 ms before the next heartbeat.
    t.mock.method(Math, 'random', () => 1);
    const server = new FakeServer();
    const named = outage(503, { reason: 'some_reason' });
    script(server, '/at-x/heartbeat', () => fine, lost, () => outage(), () => named, () => outage(429), () => outage(401), () => fine, lost, () => fine);
    server.activityTasks.push(task());
    const { subject, lines } = worker(server, { activities: [beating(9)] });
    await running(subject, async () => {
      await server.until('/at-x/complete');
      await settle();
    });
    assert.equal(server.calls('/at-x/heartbeat').length, 9);
    assert.equal(server.calls('/at-x/fail').length, 0);
    assert.equal(lines.filter((line) => line.message.startsWith('an activity heartbeat got no answer')).length, 2);
  });

  test('stops once the lease has ended that the Server last confirmed', async () => {
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', ...Array.from({ length: 1_000 }, () => lost));
    server.activityTasks.push({ ...task(), lease_expires_at: new Date(Date.now() + 150).toISOString() });
    const seen: { reason?: unknown } = {};
    const { subject } = worker(server, { activities: [beating(1_000, seen)] });
    await running(subject, async () => {
      while (seen.reason === undefined) {
        await settle();
      }
    });
    assert.ok(seen.reason instanceof ActivityStopped && seen.reason.reason === 'lease_lost', String(seen.reason));
  });

  test('a report the Server refuses still fails the heartbeat', async () => {
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', () => ({ status: 422, body: { reason: 'invalid_heartbeat_progress' } }));
    server.activityTasks.push(task());
    await running(worker(server, { activities: [beating(3)] }).subject, async () => {
      const [failed] = await server.until('/at-x/fail');
      assert.match(JSON.stringify(failed?.body), /invalid_heartbeat_progress/);
    });
  });

  // The cleanup time is over by this machine's clock, which doesn't matter: the Server refuses a stop that nobody waits for.
  for (const [title, later, confirmations] of [
    ['is repeated while the Server gives no answer', 10_000, 4],
    ['is given up after 10 minutes', 600_000, 2],
  ] as const) {
    test(`the confirmation that it stopped ${title}`, async (t) => {
      const real = performance.now.bind(performance);
      let ahead = 0;
      const server = new FakeServer();
      const receipt = { request_id: 'req-1', callback_state: 'unknown', cleanup_deadline_at: new Date(Date.now() - 60_000).toISOString() };
      script(server, '/at-x/heartbeat', () => ({ status: 200, body: { can_continue: false, cancel_requested: true } }));
      script(server, '/at-x/status', () => outage(503, { reason: 'some_reason' }), () => ({ status: 200, body: { cancel_requested: true, cancellation_acknowledgement: receipt } }));
      const refuse = (): Answer => {
        ahead += later;
        return outage(503, { reason: 'some_reason' });
      };
      script(server, '/at-x/acknowledge-cancellation', () => outage(), refuse, refuse, () => ({ status: 200, body: { acknowledged: true } }));
      t.mock.method(performance, 'now', () => real() + ahead);
      server.activityTasks.push(task());
      const { subject, lines } = worker(server, { activities: [beating(3)] });
      await running(subject, async () => {
        await server.until('/at-x/acknowledge-cancellation', confirmations);
        await settle();
      });
      assert.equal(server.calls('/at-x/acknowledge-cancellation').length, confirmations);
      assert.equal(server.calls('/at-x/status').length, 2);
      assert.equal(lines.some((line) => line.message === 'could not acknowledge the activity stop'), confirmations === 2);
    });
  }
});

describe('a worker that stops while an activity runs', () => {
  /** Stops the worker during the activity, which then finishes, and answers its reports with `answer`. */
  async function stopped(answer: () => Answer, finish = async (): Promise<void> => undefined, attempts = 1) {
    const server = new FakeServer();
    server.handlers.set('/complete', answer);
    server.activityTasks.push({ ...activityTask({ id: 'a', type: charge.name, arguments: encodeArguments([]) }), workflow_id: 'order-1', retry_policy: { max_attempts: attempts, backoff_seconds: [1] } });
    const controller = new AbortController();
    const { subject, lines } = worker(server, {
      activityShutdownGraceMs: 200,
      activities: [
        implementActivity(charge, async () => {
          controller.abort();
          await finish();
          return 'charged';
        }),
      ],
    });
    const began = performance.now();
    const error: unknown = await subject.run({ signal: controller.signal }).then(() => null, (reason: unknown) => reason);
    return { server, lines, error, seconds: (performance.now() - began) / 1000 };
  }

  test('delivers the result when the Server is back within 5 seconds, although the shutdown time is over', async () => {
    const back = performance.now() + 1_500;
    const { server, error, lines } = await stopped(() => (performance.now() < back ? outage() : undefined));
    assert.equal(error, null);
    assert.ok(server.calls('/complete').length > 1);
    assert.deepEqual(lines.filter((line) => line.level === 'error'), []);
    assert.equal(lines.some((line) => /still runs/.test(line.message)), false, 'the activity had finished');
  });

  for (const [attempts, next] of [[1, /^the activity fails: this was its last attempt of 1$/], [3, /^the Server runs the activity again, as attempt 2 of 3$/]] as const) {
    test(`ends with an error that names the activity when the Server stays away, with ${attempts} attempts`, async () => {
      const { error, lines, seconds, server } = await stopped(lost, undefined, attempts);
      assert.ok(error instanceof ActivityOutcomesLostError);
      assert.deepEqual(error.activities, [{ activityType: charge.name, workflowId: 'order-1', runId: error.activities[0]?.runId, attempt: 1 }]);
      assert.match(error.message, /test\.charge \(attempt 1, workflow order-1\)/);
      const [line] = lines.filter((each) => each.level === 'error');
      assert.equal(line?.fields['workflowId'], 'order-1');
      assert.match(String(line?.fields['next']), next);
      assert.match(String(line?.fields['error']), /fetch failed/);
      assert.ok(seconds >= 4.9 && seconds < 7, `ended after ${seconds} s`);
      assert.equal(server.calls('/deregister').length, 1);
    });
  }

  test('ends soon after a loss when the Server takes requests and never answers', { timeout: 20_000 }, async () => {
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: 'a', type: charge.name, arguments: encodeArguments([]) }));
    const controller = new AbortController();
    const { subject } = worker(server, {
      activityShutdownGraceMs: 200,
      fetch: (url, init) => {
        if (!/\/(complete|deregister)$/.test(url)) {
          return server.fetch(url, init);
        }
        controller.abort();
        return new Promise((_resolve, reject) => {
          init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
        });
      },
      activities: [implementActivity(charge, () => 'charged')],
    });
    const began = performance.now();
    await assert.rejects(subject.run({ signal: controller.signal }), ActivityOutcomesLostError);
    const seconds = (performance.now() - began) / 1000;
    assert.ok(seconds >= 6.9 && seconds < 9, `ended after ${seconds} s`);
  });

  test('gives up a request without an answer after 10 seconds, and sends the report again', { timeout: 20_000 }, async () => {
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: 'a', type: charge.name, arguments: encodeArguments([]) }));
    const controller = new AbortController();
    let silent = 1;
    const { subject } = worker(server, {
      activityShutdownGraceMs: 15_000,
      fetch: (url, init) => {
        if (!url.endsWith('/complete') || silent-- <= 0) {
          return server.fetch(url, init);
        }
        controller.abort();
        return new Promise((_resolve, reject) => {
          init.signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
        });
      },
    });
    const began = performance.now();
    await subject.run({ signal: controller.signal });
    const seconds = (performance.now() - began) / 1000;
    assert.equal(server.calls('/complete').length, 1);
    assert.ok(seconds >= 9.9 && seconds < 13, `delivered after ${seconds} s`);
  });

  test('has an answer when the Server says that the attempt is closed', async () => {
    const { error } = await stopped(() => outage(409, { reason: 'stale_attempt', recorded: false }));
    assert.equal(error, null);
  });

  test('names an activity that still runs at the end of the shutdown time', async () => {
    const { error, lines } = await stopped(() => undefined, () => new Promise((resolve) => setTimeout(resolve, 600)));
    assert.equal(error, null);
    const [line] = lines.filter((each) => /still runs at the end of the shutdown time/.test(each.message));
    assert.deepEqual([line?.fields['activityType'], line?.fields['workflowId'], line?.fields['attempt']], [charge.name, 'order-1', 1]);
  });

  test('ends as usual when it interrupted the activity, which so has no result to lose', async () => {
    const server = new FakeServer();
    server.activityTasks.push(activityTask({ id: 'a', type: charge.name, arguments: encodeArguments([]) }));
    server.handlers.set('/fail', () => outage());
    const controller = new AbortController();
    const { subject, lines } = worker(server, {
      activityShutdownGraceMs: 200,
      activities: [
        implementActivity(charge, (ctx) => {
          controller.abort();
          return new Promise((_resolve, reject) => {
            ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason as Error));
          });
        }),
      ],
    });
    await subject.run({ signal: controller.signal });
    assert.ok(server.calls('/fail').length > 1);
    assert.ok(lines.some((line) => line.level === 'warn' && /could not be told before the worker stopped that the activity was interrupted/.test(line.message)));
    assert.deepEqual(lines.filter((line) => /outcome is lost/.test(line.message)), []);
  });

  for (const [name, answer] of [
    ['refuses connections', () => Promise.reject(new TypeError('fetch failed'))],
    [
      'never answers',
      (signal: AbortSignal | null | undefined) =>
        new Promise<never>((_resolve, reject) => {
          signal?.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')));
        }),
    ],
  ] as const) {
    test(`says that a result is lost that it could not store, when the Server ${name}`, { timeout: 20_000 }, async () => {
      const server = new FakeServer();
      server.activityTasks.push({ ...activityTask({ id: 'a', type: charge.name, arguments: encodeArguments([]) }), workflow_id: 'order-1' });
      const controller = new AbortController();
      const { subject, lines } = worker(server, {
        activityShutdownGraceMs: 200,
        fetch: (url, init) => (controller.signal.aborted ? answer(init.signal) : server.fetch(url, init)),
        activities: [
          implementActivity(charge, () => {
            controller.abort();
            return 'charged';
          }),
        ],
      });
      await assert.rejects(subject.run({ signal: controller.signal }), (error: unknown) => error instanceof ActivityOutcomesLostError && /test\.charge \(attempt 1, workflow order-1\)/.test(error.message));
      assert.ok(lines.some((line) => line.level === 'error' && /its outcome is lost/.test(line.message)));
    });
  }
});

describe('The lease of a running activity', () => {
  /** What the Server answers to a renewal or a heartbeat that leaves `ms` of lease. */
  const held = (ms: number): Answer => ({ status: 200, body: { can_continue: true, cancel_requested: false, lease_renewed: true, server_time: inMs(0), lease_expires_at: inMs(ms) } });
  const claim = (ms: number, extra: Record<string, unknown> = {}): Record<string, unknown> => task({ lease_expires_at: inMs(ms), ...extra });
  /** Runs for `ms` or until its signal aborts, and never sends a heartbeat. */
  const silent = (ms: number, seen: { reason?: unknown } = {}): ActivityImplementation<[], string> =>
    implementActivity(charge, async (ctx) => {
      for (const over = Date.now() + ms; Date.now() < over && !ctx.signal.aborted; ) {
        await settle(5);
      }
      seen.reason = ctx.signal.reason;
      return 'charged';
    });

  test('is renewed without a heartbeat for as long as the activity runs, and no longer', async () => {
    const server = new FakeServer();
    script(server, '/at-x/renew-lease', ...Array.from({ length: 100 }, () => () => held(150)));
    server.activityTasks.push(claim(150));
    const { subject } = worker(server, { activities: [silent(500)] });
    await running(subject, async () => {
      await server.until('/at-x/complete');
      const renewed = server.calls('/at-x/renew-lease');
      assert.ok(renewed.length >= 4, String(renewed.length));
      assert.deepEqual(Object.keys(renewed[0]?.body ?? {}).sort(), ['activity_attempt_id', 'lease_owner', 'registration_token']);
      await settle();
      assert.equal(server.calls('/at-x/renew-lease').length, renewed.length);
    });
    assert.equal(server.calls('/at-x/heartbeat').length, 0);
  });

  test('is renewed in time after a heartbeat made it shorter', async () => {
    const server = new FakeServer();
    script(server, '/at-x/heartbeat', () => held(150));
    script(server, '/at-x/renew-lease', () => held(60_000));
    server.activityTasks.push(claim(60_000));
    const beatsOnce = implementActivity(charge, async (ctx) => {
      await ctx.heartbeat();
      await settle(300);
      return 'charged';
    });
    await running(worker(server, { activities: [beatsOnce] }).subject, async () => {
      await server.until('/at-x/complete');
    });
    assert.equal(server.calls('/at-x/renew-lease').length, 1);
  });

  for (const [title, refusal, reason] of [
    ['a cancellation', { reason: 'activity_cancelled', cancel_requested: true, can_continue: false }, 'cancelled'],
    ['an attempt that another worker has', { reason: 'stale_attempt', cancel_requested: false, can_continue: false }, 'lease_lost'],
    ['a heartbeat timeout', { reason: 'heartbeat_timeout', cancel_requested: false, can_continue: false }, 'lease_lost'],
  ] as const) {
    test(`${title} in the answer to a renewal stops the activity`, async () => {
      const server = new FakeServer();
      script(server, '/at-x/renew-lease', () => ({ status: 409, body: refusal }));
      server.activityTasks.push(claim(150));
      const seen: { reason?: unknown } = {};
      const { subject } = worker(server, { activities: [silent(2_000, seen)] });
      await running(subject, async () => {
        while (seen.reason === undefined) {
          await settle(5);
        }
      });
      assert.ok(seen.reason instanceof ActivityStopped && seen.reason.reason === reason, String(seen.reason));
      assert.equal(server.calls('/at-x/renew-lease').length, 1);
    });
  }

  test('is asked for again while the Server gives no answer', async () => {
    const server = new FakeServer();
    script(server, '/at-x/renew-lease', lost, () => outage(), () => held(60_000));
    server.activityTasks.push(claim(3_000));
    const { subject, lines } = worker(server, { activities: [silent(2_500)] });
    await running(subject, async () => {
      await server.until('/at-x/complete', 1, 5_000);
    });
    assert.equal(server.calls('/at-x/renew-lease').length, 3);
    assert.equal(lines.filter((line) => line.message.startsWith('an activity lease renewal got no answer')).length, 1);
  });

  test('ends the activity when it is over and the Server never answered', async () => {
    const server = new FakeServer();
    script(server, '/at-x/renew-lease', ...Array.from({ length: 1_000 }, () => lost));
    server.activityTasks.push(claim(300));
    const seen: { reason?: unknown } = {};
    const began = Date.now();
    await running(worker(server, { activities: [silent(2_500, seen)] }).subject, async () => {
      while (seen.reason === undefined) {
        await settle(5);
      }
    });
    assert.ok(seen.reason instanceof ActivityStopped && seen.reason.reason === 'lease_lost', String(seen.reason));
    assert.ok(Date.now() - began >= 250);
  });

  test('is renewed during the shutdown grace period, and not after it', async () => {
    const server = new FakeServer();
    script(server, '/at-x/renew-lease', ...Array.from({ length: 100 }, () => () => held(90)));
    server.activityTasks.push(claim(90));
    let started = false;
    const deaf = implementActivity(charge, async () => {
      started = true;
      await settle(900);
      return 'charged';
    });
    const { subject } = worker(server, { activities: [deaf], activityShutdownGraceMs: 300 });
    const stop = new AbortController();
    const ended = subject.run({ signal: stop.signal });
    while (!started) {
      await settle(5);
    }
    const before = server.calls('/at-x/renew-lease').length;
    stop.abort();
    await settle(450);
    const after = server.calls('/at-x/renew-lease').length;
    assert.ok(after >= before + 3, `${before}, ${after}`);
    await settle(200);
    assert.equal(server.calls('/at-x/renew-lease').length, after);
    await ended;
  });
});

describe('Poll backoff after an outage', () => {
  test('caps failed poll waits at 5 seconds with jitter and resumes once the Server is back', async () => {
    const server = new FakeServer();
    let outagesLeft = 16;
    let captureNextSleep = false;
    const pollWaits: number[] = [];
    server.handlers.set('/worker/activity-tasks/poll', () => {
      if (outagesLeft > 0) {
        outagesLeft--;
        captureNextSleep = true;
        return outage(503);
      }
      return undefined;
    });
    server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));

    const realSetTimeout = globalThis.setTimeout;
    const wrapped = ((fn: (...args: unknown[]) => void, ms?: number, ...args: unknown[]) => {
      if (captureNextSleep && typeof ms === 'number' && ms >= 100) {
        captureNextSleep = false;
        pollWaits.push(ms);
        return realSetTimeout(fn, 1, ...args);
      }
      return realSetTimeout(fn, ms, ...args);
    }) as typeof setTimeout;
    globalThis.setTimeout = wrapped;
    try {
      const { subject } = worker(server, {
        activities: [implementActivity(charge, async () => 'charged')],
      });
      await running(subject, async () => {
        await server.until('/at-x/complete', 1, 5_000);
      });
    } finally {
      globalThis.setTimeout = realSetTimeout;
    }

    assert.equal(pollWaits.length, 16, `expected 16 failed-poll waits, got ${pollWaits.length}`);
    for (const [index, wait] of pollWaits.entries()) {
      assert.ok(wait <= 5_000, `poll wait #${index + 1} exceeded 5000 ms: ${wait}`);
    }
    const saturated = pollWaits.slice(5);
    for (const wait of saturated) {
      assert.ok(wait >= 2_500 && wait <= 5_000, `saturated poll wait outside [2500, 5000] ms: ${wait}`);
    }
    assert.ok(new Set(saturated).size > 1, `poll waits should keep random jitter: ${JSON.stringify(saturated)}`);
  });
});

describe('A true condition before a local activity', () => {
  const go = defineSignal<[]>('test.go');
  const flow = defineWorkflow(
    'test.confirmed',
    async (ctx) => {
      let gone = false;
      ctx.setSignalHandler(go, () => {
        gone = true;
      });
      await ctx.condition('gone', () => gone, { timeout: 600 });
      await ctx.localActivity(charge);
      return ctx.cancellationScope(async () => 'done');
    },
    { signals: [go] },
  );
  const start = async (server: FakeServer): Promise<void> => {
    server.capabilities = { ...server.capabilities, local_activities: { supported: true, version: 1, command_type: 'record_local_activity' } };
    const history = new History();
    const run = new WorkflowRun(flow, {});
    history.record((await run.activate(history.events, history.handOut())).steps);
    run.dispose();
    history.signal(go.name);
    history.handOut();
    server.workflowTasks.push({ ...workflowTask({ run: 'r1', type: flow.name, arguments: encodeArguments([]), events: history.events.map(({ event_type, payload }) => [event_type, event_type === 'SignalReceived' ? { ...payload, arguments: encodeArguments([]) } : payload]) }), lease_expires_at: inMs(60_000) });
  };
  const checkpoint = '/cancellation-scopes/checkpoint';

  test('is recorded first, and the checkpoint after the activity has an ID of its own', async () => {
    const server = new FakeServer();
    const accepted = (next_sequence: number) => () => ({ status: 200, body: { checkpointed: true, next_sequence } });
    script(server, checkpoint, accepted(2), lost, accepted(3));
    server.handlers.set('/cancellation-scopes/open', () => ({ status: 200, body: { opened: true, scope_id: 's1', sequence: 3 } }));
    await start(server);
    const { subject, starts } = worker(server, { workflows: [flow] });
    await running(subject, async () => {
      await server.until('/complete', 1, 6_000);
    });
    const sent = server.calls(checkpoint).map(({ body }) => body);
    assert.deepEqual(
      sent.map((body) => [body['start_sequence'], (body['commands'] as Array<Record<string, unknown>>).map(({ type }) => type)]),
      [[2, ['resolve_condition_wait']], [2, ['record_local_activity']], [2, ['record_local_activity']]],
    );
    assert.notEqual(sent[1]?.['checkpoint_id'], sent[0]?.['checkpoint_id']);
    assert.deepEqual(sent[2], sent[1]);
    assert.deepEqual([starts(), server.calls('/fail').length], [1, 0]);
  });

  test('that the Server refuses fails the task before the activity runs', async () => {
    const server = new FakeServer();
    server.handlers.set(checkpoint, () => outage(409, { reason: 'condition_wait_not_open' }));
    await start(server);
    const { subject, starts } = worker(server, { workflows: [flow] });
    await running(subject, async () => {
      await server.until('/fail', 1, 6_000);
    });
    assert.match(JSON.stringify(server.calls('/fail')[0]?.body['failure']), /condition_wait_not_open/);
    assert.equal(starts(), 0);
  });
});

describe("A scope's delivery that waits for a step to stop", () => {
  const update = defineUpdate<[], number>('test.add');
  const flow = defineWorkflow(
    'test.owed',
    async (ctx, handles: boolean) => {
      if (handles) {
        ctx.setUpdateHandler(update, () => 1);
      }
      return ctx.cancellationScope(async (scope) => scope.sleep(600)).catch(() => 'stopped');
    },
    { updates: [update] },
  );
  const scope: Array<[string, Record<string, unknown>]> = [
    ['WorkflowStarted', {}],
    ['CancellationScopeOpened', { scope_id: 's1', parent_scope_id: 'root', sequence: 1 }],
    ['CancellationScopeRequested', { scope_id: 's1', parent_scope_id: 'root', request_id: 'c1', reason: 'stop' }],
    ['TimerScheduled', { sequence: 2, timer_id: 't1', delay_seconds: 600, cancellation_scope_id: 's1' }],
  ];
  const added: Array<[string, Record<string, unknown>]> = [
    ['UpdateAccepted', { update_id: 'u1', update_name: 'test.add', arguments: encodeArguments([]) }],
    ['UpdateApplied', { update_id: 'u1', update_name: 'test.add', arguments: encodeArguments([]), sequence: 3 }],
  ];
  const child = (): Answer => outage(409, { reason: 'cancellation_scope_child_completion_not_established' });
  const activity = (): Answer => ({ status: 200, body: { prepared: true, delivered: false, reason: 'cancellation_scope_activity_stop_not_acknowledged' } });
  for (const [name, events, handles, held] of [
    ['gives the task back', scope, true, child],
    ['gives the task back while an activity has not stopped', scope, true, activity],
    ["gives the task back once it has sent an update's answer", [...scope, ...added], true, child],
    ['gives a task back whose update has no handler yet', [...scope, ...added], false, child],
    ['gives such a task back for an activity too', [...scope, ...added], false, activity],
  ] as const) {
    test(name, async () => {
      const server = new FakeServer();
      const asked = held === child ? '/cancellation-scopes/prepare' : '/cancellation-scopes/deliver';
      const answer = (): Answer => ({ status: 200, body: { prepared: true, delivered: true } });
      server.handlers.set('/cancellation-scopes/prepare', answer);
      server.handlers.set('/cancellation-scopes/deliver', answer);
      script(server, asked, held, answer);
      server.handlers.set('/cancellation-scopes/checkpoint', () => ({ status: 200, body: { checkpointed: true } }));
      const task = { ...workflowTask({ run: 'r1', type: flow.name, arguments: encodeArguments([handles]), events: [...events] }), lease_expires_at: inMs(60_000) };
      server.workflowTasks.push(task);
      const { subject } = worker(server, { workflows: [flow] });
      await running(subject, async () => {
        const [given] = await server.until('/fail');
        assert.equal((given?.body['failure'] as Record<string, unknown>)['type'], 'WorkflowTaskWaitingForHistory');
      });
      assert.equal(server.calls(asked).length, 1);
      assert.equal(server.calls('/cancellation-scopes/checkpoint').length, events.length > scope.length && handles ? 1 : 0);
    });
  }
});
