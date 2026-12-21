import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  defineActivity,
  defineSignal,
  defineWorkflow,
  encodeArguments,
  implementActivity,
  SDK_VERSION,
  toEnvelope,
  Worker,
  type WorkerOptions,
} from '../../src/index.ts';
import type { HistoryEvent } from '../../src/workflow/protocol.ts';
import { historyBytes, preferEventWithLateSequence, reconcileFullHistory, sameHistoryEvent, StickyState } from '../../src/workflow/sticky.ts';
import { FakeServer } from './fake-server.ts';

function rawWorkflowTask(fields: Record<string, unknown>): Record<string, unknown> {
  return {
    workflow_task_attempt: 1,
    lease_owner: 'worker-sticky-1',
    next_history_page_token: null,
    ...fields,
  };
}

const step = defineActivity<[string], string>('sticky.step');
const ping = defineSignal<[string]>('sticky.ping');

const twoStep = defineWorkflow('sticky.two-step', async (ctx, name: string) => {
  const first = await ctx.activity(step, `${name}-1`);
  const second = await ctx.activity(step, `${name}-2`);
  return `${first}:${second}`;
});

const signalWorkflow = defineWorkflow(
  'sticky.signal-flow',
  async (ctx) => {
    const [first] = await ctx.waitForSignal(ping);
    const second = await ctx.activity(step, first);
    return second;
  },
  { signals: [ping] },
);

function createWorker(server: FakeServer, options: Partial<WorkerOptions> = {}): Worker {
  return new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'sticky-q',
    workerId: 'worker-sticky-1',
    fetch: server.fetch,
    workflows: [twoStep],
    activities: [implementActivity(step, async (_ctx, v) => `ok:${v}`)],
    ...options,
  });
}

async function running(subject: Worker, body: (stop: () => Promise<void>) => Promise<void>): Promise<void> {
  const controller = new AbortController();
  const done = subject.run({ signal: controller.signal });
  try {
    await body(async () => {
      controller.abort();
      await done;
    });
  } finally {
    controller.abort();
    await done;
  }
}

function withSuffixClusterInfo(server: FakeServer, supported = true): void {
  server.handlers.set('/cluster/info', () => ({
    status: 200,
    body: {
      capabilities: {},
      worker_protocol: {
        server_capabilities: supported ? { sticky_history_suffix: { supported: true, version: 1 } } : {},
      },
    },
  }));
}

function started(sequence = 1, args: readonly unknown[] = ['ada']): HistoryEvent {
  return {
    sequence,
    id: `ev-${sequence}`,
    event_type: 'WorkflowStarted',
    payload: { arguments: encodeArguments(args), workflow_type: 'sticky.two-step' },
  };
}

function activityScheduled(sequence: number, commandSequence: number, arg: string): HistoryEvent {
  return {
    sequence,
    id: `ev-${sequence}`,
    event_type: 'ActivityScheduled',
    payload: {
      sequence: commandSequence,
      activity_execution_id: `ax-${commandSequence}`,
      activity_type: 'sticky.step',
      arguments: encodeArguments([arg]),
      task_queue: 'sticky-q',
    },
  };
}

function activityCompleted(sequence: number, commandSequence: number, value: string): HistoryEvent {
  return {
    sequence,
    id: `ev-${sequence}`,
    event_type: 'ActivityCompleted',
    payload: {
      sequence: commandSequence,
      result: toEnvelope(value),
    },
  };
}

describe('Sticky execution registration', () => {
  test('registers sticky_execution and sticky_history_suffix when cluster info advertises suffixes', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, true);
    await running(createWorker(server), async () => {
      const [registration] = await server.until('/worker/register');
      const caps = registration?.body['capabilities'] as string[];
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.ok(caps.includes('sticky_execution'));
      assert.ok(caps.includes('sticky_history_suffix'));
      assert.deepEqual(manifest['sticky_execution'], { supported: true, minimum_protocol_version: '1.18' });
    });
  });

  test('omits sticky_history_suffix when cluster info does not advertise it', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, false);
    await running(createWorker(server), async () => {
      const [registration] = await server.until('/worker/register');
      const caps = registration?.body['capabilities'] as string[];
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.ok(caps.includes('sticky_execution'));
      assert.ok(!caps.includes('sticky_history_suffix'));
      assert.deepEqual(manifest['sticky_execution'], { supported: true, minimum_protocol_version: '1.18' });
    });
  });

  test('disables sticky_execution for stickyCacheSize 0 and for activity-only workers', async () => {
    const coldServer = new FakeServer();
    withSuffixClusterInfo(coldServer, true);
    await running(createWorker(coldServer, { stickyCacheSize: 0 }), async () => {
      const [registration] = await coldServer.until('/worker/register');
      const caps = registration?.body['capabilities'] as string[];
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.ok(!caps.includes('sticky_execution'));
      assert.ok(!caps.includes('sticky_history_suffix'));
      assert.deepEqual(manifest['sticky_execution'], { supported: false });
    });

    const activityOnlyServer = new FakeServer();
    withSuffixClusterInfo(activityOnlyServer, true);
    await running(createWorker(activityOnlyServer, { workflows: [] }), async () => {
      const [registration] = await activityOnlyServer.until('/worker/register');
      const caps = registration?.body['capabilities'] as string[];
      const manifest = registration?.body['capability_manifest'] as Record<string, unknown>;
      assert.ok(!caps.includes('sticky_execution'));
      assert.ok(!caps.includes('sticky_history_suffix'));
      assert.deepEqual(manifest['sticky_execution'], { supported: false });
    });
  });

  test('validates stickyCacheTtlSeconds bounds', () => {
    const server = new FakeServer();
    assert.throws(() => createWorker(server, { stickyCacheTtlSeconds: 0 }), TypeError);
    assert.throws(() => createWorker(server, { stickyCacheTtlSeconds: 3601 }), TypeError);
  });
});

describe('Sticky execution claims, suffix merge and miss refetch', () => {
  test('sends sticky_cache on open completions, merges suffixes on hit and omits sticky_cache on terminal close', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, true);
    const e1 = started(1, ['ada']);
    const e2 = activityScheduled(2, 1, 'ada-1');
    const e3 = activityCompleted(3, 1, 'ok:ada-1');
    const e4 = activityScheduled(4, 2, 'ada-2');
    const e5 = activityCompleted(5, 2, 'ok:ada-2');

    server.workflowTasks.push(
      rawWorkflowTask({
        task_id: 'wt-1',
        workflow_id: 'wf-sticky',
        run_id: 'run-sticky',
        workflow_type: 'sticky.two-step',
        lease_owner: 'worker-sticky-1',
        arguments: encodeArguments(['ada']),
        sticky_replay_mode: 'cold_replay',
        history_after_sequence: 0,
        history_last_sequence: 1,
        history_events: [e1],
      }),
    );

    await running(createWorker(server, { buildId: 'build-42', stickyCacheTtlSeconds: 120 }), async () => {
      const [firstComplete] = await server.until('/wt-1/complete');
      assert.deepEqual(firstComplete?.body['sticky_cache'], {
        worker_id: 'worker-sticky-1',
        workflow_id: 'wf-sticky',
        run_id: 'run-sticky',
        build_id: 'build-42',
        ttl_seconds: 120,
        history_last_sequence: 1,
        metrics: { hit: 0, miss: 1, eviction: 0, forced_cold_replay: 0 },
      });

      // Deliver task 2 with only the suffix after sequence 1.
      server.workflowTasks.push(
        rawWorkflowTask({
          task_id: 'wt-2',
          workflow_id: 'wf-sticky',
          run_id: 'run-sticky',
          workflow_type: 'sticky.two-step',
          lease_owner: 'worker-sticky-1',
          arguments: encodeArguments(['ada']),
          sticky_replay_mode: 'sticky_hit_expected',
          history_after_sequence: 1,
          history_last_sequence: 3,
          history_events: [e2, e3],
        }),
      );
      server.wake();

      const [secondComplete] = await server.until('/wt-2/complete');
      assert.equal(server.calls('/history').length, 0, 'a suffix hit must not refetch history');
      assert.deepEqual(secondComplete?.body['sticky_cache'], {
        worker_id: 'worker-sticky-1',
        workflow_id: 'wf-sticky',
        run_id: 'run-sticky',
        build_id: 'build-42',
        ttl_seconds: 120,
        history_last_sequence: 3,
        metrics: { hit: 1, miss: 1, eviction: 0, forced_cold_replay: 0 },
      });

      // Deliver task 3 as a suffix after sequence 3; this completes the workflow.
      server.workflowTasks.push(
        rawWorkflowTask({
          task_id: 'wt-3',
          workflow_id: 'wf-sticky',
          run_id: 'run-sticky',
          workflow_type: 'sticky.two-step',
          lease_owner: 'worker-sticky-1',
          arguments: encodeArguments(['ada']),
          sticky_replay_mode: 'sticky_hit_expected',
          history_after_sequence: 3,
          history_last_sequence: 5,
          history_events: [e4, e5],
        }),
      );
      server.wake();

      const [thirdComplete] = await server.until('/wt-3/complete');
      assert.equal(server.calls('/history').length, 0, 'the closing suffix hit must not refetch history');
      assert.equal('sticky_cache' in (thirdComplete?.body ?? {}), false, 'terminal completion omits sticky_cache');
      const commands = thirdComplete?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(commands[0]?.['type'], 'complete_workflow');
    });
  });

  test('omits history_last_sequence from sticky_cache when sticky_history_suffix was not negotiated', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, false);
    server.workflowTasks.push(
      rawWorkflowTask({
        task_id: 'wt-nosuffix',
        workflow_id: 'wf-nosuffix',
        run_id: 'run-nosuffix',
        workflow_type: 'sticky.two-step',
        lease_owner: 'worker-sticky-1',
        arguments: encodeArguments(['ada']),
        history_events: [started(1, ['ada'])],
      }),
    );

    await running(createWorker(server), async () => {
      const [complete] = await server.until('/wt-nosuffix/complete');
      const sticky = complete?.body['sticky_cache'] as Record<string, unknown>;
      assert.equal(sticky['build_id'], `durable-workflow-typescript/${SDK_VERSION}`);
      assert.equal('history_last_sequence' in sticky, false);
    });
  });

  test('refetches full history from sequence 1 on a suffix miss and never activates on the suffix alone', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, true);
    const e1 = started(1, ['ada']);
    const e2 = activityScheduled(2, 1, 'ada-1');
    const e3 = activityCompleted(3, 1, 'ok:ada-1');

    const historyTokens: Array<unknown> = [];
    server.handlers.set('/wt-miss/history', (body) => {
      const token = body['next_history_page_token'];
      historyTokens.push(token ?? null);
      if (token === undefined || token === null) {
        return { status: 200, body: { history_events: [e1, e2], next_history_page_token: 'page-2' } };
      }
      if (token === 'page-2') {
        return { status: 200, body: { history_events: [e3], next_history_page_token: null } };
      }
      return { status: 400, body: { reason: 'bad_cursor' } };
    });

    // Run is NOT in the cache yet, yet the claim carries only a suffix after sequence 1.
    server.workflowTasks.push(
      rawWorkflowTask({
        task_id: 'wt-miss',
        workflow_id: 'wf-miss',
        run_id: 'run-miss',
        workflow_type: 'sticky.two-step',
        lease_owner: 'worker-sticky-1',
        arguments: encodeArguments(['ada']),
        sticky_replay_mode: 'sticky_hit_expected',
        history_after_sequence: 1,
        history_last_sequence: 3,
        history_events: [e2, e3],
      }),
    );

    await running(createWorker(server), async () => {
      const [complete] = await server.until('/wt-miss/complete');
      assert.deepEqual(historyTokens, [null, 'page-2'], 'must refetch from sequence 1 without cursor and page through');
      const sticky = complete?.body['sticky_cache'] as Record<string, unknown>;
      assert.equal(sticky['history_last_sequence'], 3);
      assert.deepEqual(sticky['metrics'], { hit: 0, miss: 1, eviction: 0, forced_cold_replay: 0 });
    });
  });

  test('replays cold and counts forced_cold_replay when Native sets sticky_replay_mode to forced_cold_replay', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, true);
    let executions = 0;
    const counting = defineWorkflow('sticky.counting', async (ctx) => {
      executions++;
      const a = await ctx.activity(step, 'one');
      const b = await ctx.activity(step, 'two');
      return `${a}:${b}`;
    });

    const e1 = started(1, []);
    const e2 = activityScheduled(2, 1, 'one');
    const e3 = activityCompleted(3, 1, 'ok:one');

    server.workflowTasks.push(
      rawWorkflowTask({
        task_id: 'wt-f1',
        workflow_id: 'wf-forced',
        run_id: 'run-forced',
        workflow_type: 'sticky.counting',
        lease_owner: 'worker-sticky-1',
        arguments: encodeArguments([]),
        sticky_replay_mode: 'cold_replay',
        history_after_sequence: 0,
        history_last_sequence: 1,
        history_events: [e1],
      }),
    );

    await running(createWorker(server, { workflows: [counting] }), async () => {
      await server.until('/wt-f1/complete');
      assert.equal(executions, 1);

      // Even though run-forced is cached, Native marks this claim forced_cold_replay.
      server.workflowTasks.push(
        rawWorkflowTask({
          task_id: 'wt-f2',
          workflow_id: 'wf-forced',
          run_id: 'run-forced',
          workflow_type: 'sticky.counting',
          lease_owner: 'worker-sticky-1',
          arguments: encodeArguments([]),
          sticky_replay_mode: 'forced_cold_replay',
          history_after_sequence: 0,
          history_last_sequence: 3,
          history_events: [e1, e2, e3],
        }),
      );
      server.wake();

      const [secondComplete] = await server.until('/wt-f2/complete');
      assert.equal(executions, 2, 'forced_cold_replay must drop the warm run and replay from scratch');
      const sticky = secondComplete?.body['sticky_cache'] as Record<string, unknown>;
      assert.deepEqual(sticky['metrics'], { hit: 0, miss: 2, eviction: 0, forced_cold_replay: 1 });
    });
  });
});

describe('An outcome recorded while a signal task was leased', () => {
  test('replays cold instead of continuing the warm run, which saw the signal first', async () => {
    const flagged = defineWorkflow(
      'sticky.flagged',
      async (ctx) => {
        let flag = 'unset';
        ctx.setSignalHandler(ping, (value) => {
          flag = value;
        });
        await ctx.activity(step, 'first');
        return ctx.activity(step, flag);
      },
      { signals: [ping] },
    );
    const server = new FakeServer();
    withSuffixClusterInfo(server, true);
    const task = (id: string, after: number, events: HistoryEvent[], fields: Record<string, unknown> = {}): Record<string, unknown> =>
      rawWorkflowTask({
        task_id: id,
        workflow_id: 'wf-flagged',
        run_id: 'run-flagged',
        workflow_type: 'sticky.flagged',
        arguments: encodeArguments([]),
        sticky_replay_mode: after === 0 ? 'cold_replay' : 'sticky_hit_expected',
        history_after_sequence: after,
        history_last_sequence: after + events.length,
        history_events: events,
        ...fields,
      });
    const received: HistoryEvent = { sequence: 3, id: 'ev-3', event_type: 'SignalReceived', payload: { signal_id: 's-1', signal_name: 'sticky.ping', signal_wait_id: 'signal-command:s-1', arguments: encodeArguments(['set']) } };
    const applied: HistoryEvent = { sequence: 5, id: 'ev-5', event_type: 'SignalApplied', payload: { signal_id: 's-1', signal_name: 'sticky.ping', signal_wait_id: 'signal-command:s-1', arguments: encodeArguments(['set']) } };
    server.workflowTasks.push(task('wt-1', 0, [started(1, [])]));
    await running(createWorker(server, { workflows: [flagged] }), async () => {
      await server.until('/wt-1/complete');
      server.workflowTasks.push(task('wt-2', 1, [activityScheduled(2, 1, 'first'), received], { resume_source_kind: 'workflow_signal', workflow_signal_id: 's-1' }));
      server.wake();
      // The signal's task sends no command, so it waits for history.
      await server.until('/wt-2/fail');
      server.workflowTasks.push(task('wt-3', 3, [activityCompleted(4, 1, 'ok:first'), applied]));
      server.wake();
      const [completion] = await server.until('/wt-3/complete');
      const [command] = completion?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(command?.['type'], 'schedule_activity');
      assert.deepEqual(command?.['arguments'], encodeArguments(['unset']));
    });
  });
});

describe('Sticky histories that cannot be replayed', () => {
  function suffixClaim(run: string, events: HistoryEvent[]): Record<string, unknown> {
    return rawWorkflowTask({
      task_id: `wt-${run}`,
      workflow_id: `wf-${run}`,
      run_id: run,
      workflow_type: 'sticky.two-step',
      arguments: encodeArguments(['ada']),
      sticky_replay_mode: 'sticky_hit_expected',
      history_after_sequence: 1,
      history_last_sequence: 3,
      history_events: events,
    });
  }

  for (const [name, pages, message] of [
    ['ends before the claim does', () => ({ history_events: [started(1)], next_history_page_token: null }), /does not reach the end/],
    ['repeats a page cursor', () => ({ history_events: [], next_history_page_token: 'again' }), /repeats an earlier next_history_page_token/],
    ['has a gap', () => ({ history_events: [started(1), activityCompleted(3, 1, 'ok')], next_history_page_token: null }), /has a gap/],
  ] as const) {
    test(`a refetched history that ${name} fails the task without running workflow code`, async () => {
      const server = new FakeServer();
      withSuffixClusterInfo(server, true);
      server.handlers.set('/wt-short/history', () => ({ status: 200, body: pages() }));
      let executions = 0;
      const counting = defineWorkflow('sticky.two-step', async () => {
        executions++;
      });
      server.workflowTasks.push(suffixClaim('short', [activityScheduled(2, 1, 'ada-1'), activityCompleted(3, 1, 'ok')]));
      await running(createWorker(server, { workflows: [counting] }), async () => {
        const [failed] = await server.until('/wt-short/fail');
        assert.match(String((failed?.body['failure'] as Record<string, unknown>)['message']), message);
      });
      assert.equal(executions, 0);
      assert.equal(server.calls('/wt-short/complete').length, 0);
    });
  }

  test('a full claim whose history ends early fails the task', async () => {
    const server = new FakeServer();
    server.workflowTasks.push({ ...suffixClaim('full', [started(1)]), sticky_replay_mode: 'cold_replay', history_after_sequence: 0 });
    await running(createWorker(server), async () => {
      const [failed] = await server.until('/wt-full/fail');
      assert.match(String((failed?.body['failure'] as Record<string, unknown>)['message']), /does not reach the end/);
    });
  });
});

describe('StickyState bounds', () => {
  const history = (text: string): HistoryEvent[] => [{ sequence: 1, id: 'ev-1', event_type: 'WorkflowStarted', payload: { text } }];

  test('evicts the oldest histories past the byte bound and keeps none that alone exceeds it', () => {
    const evicted: string[] = [];
    const one = history('x'.repeat(100));
    const state = new StickyState({ maxBytes: historyBytes(one) * 2, onEvict: (runId) => evicted.push(runId) });
    for (const run of ['a', 'b', 'c']) {
      assert.equal(state.set('wf', run, 'build', one, 60), true);
    }
    assert.deepEqual(evicted, ['a']);
    assert.equal(state.size, 2);
    const large = history('x'.repeat(1000));
    assert.equal(state.fits(large), false);
    assert.equal(state.set('wf', 'b', 'build', large, 60), false);
    assert.equal(state.take('b'), undefined, 'the older history of the run is dropped too');
    assert.deepEqual(state.metrics(), { hit: 0, miss: 0, eviction: 1, forced_cold_replay: 0 });
  });

  test('a task of any run evicts every expired history', () => {
    let now = 0;
    const evicted: string[] = [];
    const state = new StickyState({ now: () => now, onEvict: (runId) => evicted.push(runId) });
    state.set('wf', 'a', 'build', history('a'), 10);
    now = 5_000;
    state.set('wf', 'b', 'build', history('b'), 10);
    now = 10_000;
    assert.equal(state.take('unknown'), undefined);
    assert.deepEqual(evicted, ['a']);
    assert.equal(state.take('b')?.runId, 'b');
    assert.equal(state.size, 0);
  });
});

describe('Late SignalReceived.payload.workflow_sequence rule (OpenAPI 107)', () => {
  const signalWithoutSeq: HistoryEvent = {
    sequence: 2,
    id: 'sig-ev-2',
    event_type: 'SignalReceived',
    payload: { signal_id: 'sig-1', signal_name: 'sticky.ping', arguments: encodeArguments(['hello']) },
  };
  const signalWithSeq5: HistoryEvent = {
    sequence: 2,
    id: 'sig-ev-2',
    event_type: 'SignalReceived',
    payload: { signal_id: 'sig-1', signal_name: 'sticky.ping', arguments: encodeArguments(['hello']), workflow_sequence: 5 },
  };
  const signalWithSeq6: HistoryEvent = {
    sequence: 2,
    id: 'sig-ev-2',
    event_type: 'SignalReceived',
    payload: { signal_id: 'sig-1', signal_name: 'sticky.ping', arguments: encodeArguments(['hello']), workflow_sequence: 6 },
  };

  test('matches in both directions when exactly one side lacks workflow_sequence, and rejects conflicting values', () => {
    assert.equal(sameHistoryEvent(signalWithoutSeq, signalWithSeq5), true);
    assert.equal(sameHistoryEvent(signalWithSeq5, signalWithoutSeq), true);
    assert.equal(sameHistoryEvent(signalWithSeq5, signalWithSeq5), true);
    assert.equal(sameHistoryEvent(signalWithSeq5, signalWithSeq6), false);

    assert.deepEqual(preferEventWithLateSequence(signalWithoutSeq, signalWithSeq5), signalWithSeq5);
    assert.deepEqual(preferEventWithLateSequence(signalWithSeq5, signalWithoutSeq), signalWithSeq5);

    const otherPayload: HistoryEvent = {
      ...signalWithSeq5,
      payload: { ...signalWithSeq5.payload, signal_name: 'sticky.other' },
    };
    assert.equal(sameHistoryEvent(signalWithoutSeq, otherPayload), false);

    const nonSignalA: HistoryEvent = { sequence: 2, id: 'e2', event_type: 'TimerStarted', payload: { timer_id: 't1' } };
    const nonSignalB: HistoryEvent = { sequence: 2, id: 'e2', event_type: 'TimerStarted', payload: { timer_id: 't1', workflow_sequence: 5 } };
    assert.equal(sameHistoryEvent(nonSignalA, nonSignalB), false);
  });

  test('reconcileFullHistory keeps the copy with workflow_sequence and returns null on conflict', () => {
    const e1 = started(1, []);
    const mergedForward = reconcileFullHistory([e1, signalWithoutSeq], [e1, signalWithSeq5]);
    assert.ok(mergedForward !== null);
    assert.deepEqual(mergedForward[1], signalWithSeq5);

    const mergedReverse = reconcileFullHistory([e1, signalWithSeq5], [e1, signalWithoutSeq]);
    assert.ok(mergedReverse !== null);
    assert.deepEqual(mergedReverse[1], signalWithSeq5);

    assert.equal(reconcileFullHistory([e1, signalWithSeq5], [e1, signalWithSeq6]), null);
  });

  test('worker hits cache on late workflow_sequence and falls back to cold replay on mismatch without failing the task', async () => {
    const server = new FakeServer();
    withSuffixClusterInfo(server, false);
    let runs = 0;
    const trackedSignal = defineWorkflow(
      'sticky.signal-tracked',
      async (ctx) => {
        runs++;
        const [msg] = await ctx.waitForSignal(ping);
        return await ctx.activity(step, msg);
      },
      { signals: [ping] },
    );

    const e1 = started(1, []);
    const waitOpened: HistoryEvent = {
      sequence: 2,
      id: 'ev-2',
      event_type: 'SignalWaitOpened',
      payload: { sequence: 1, signal_wait_id: 'sw-1', signal_name: 'sticky.ping' },
    };
    const sigBefore: HistoryEvent = {
      sequence: 3,
      id: 'ev-3',
      event_type: 'SignalReceived',
      payload: { signal_id: 'sig-1', signal_wait_id: 'sw-1', signal_name: 'sticky.ping', arguments: encodeArguments(['go']) },
    };
    const sigAfter: HistoryEvent = {
      sequence: 3,
      id: 'ev-3',
      event_type: 'SignalReceived',
      payload: { signal_id: 'sig-1', signal_wait_id: 'sw-1', signal_name: 'sticky.ping', arguments: encodeArguments(['go']), workflow_sequence: 4 },
    };
    const sigConflict: HistoryEvent = {
      sequence: 3,
      id: 'ev-3',
      event_type: 'SignalReceived',
      payload: { signal_id: 'sig-1', signal_wait_id: 'sw-1', signal_name: 'sticky.ping', arguments: encodeArguments(['go']), workflow_sequence: 99 },
    };
    const sigApplied: HistoryEvent = {
      sequence: 4,
      id: 'ev-4',
      event_type: 'SignalApplied',
      payload: { sequence: 1, signal_id: 'sig-1', signal_wait_id: 'sw-1', signal_name: 'sticky.ping', value: toEnvelope('go') },
    };
    const actScheduled = activityScheduled(5, 2, 'go');
    const actDone = activityCompleted(6, 2, 'ok:go');

    server.workflowTasks.push(
      rawWorkflowTask({
        task_id: 'wt-s1',
        workflow_id: 'wf-sig',
        run_id: 'run-sig',
        workflow_type: 'sticky.signal-tracked',
        lease_owner: 'worker-sticky-1',
        arguments: encodeArguments([]),
        history_events: [e1, waitOpened, sigBefore],
        resume_source_kind: 'workflow_signal',
        workflow_signal_id: 'sig-1',
      }),
    );

    await running(createWorker(server, { workflows: [trackedSignal, signalWorkflow] }), async () => {
      await server.until('/wt-s1/complete');
      assert.equal(runs, 1);

      // Next task arrives with workflow_sequence added on event 3: sticky hit (no cold replay).
      server.workflowTasks.push(
        rawWorkflowTask({
          task_id: 'wt-s2',
          workflow_id: 'wf-sig',
          run_id: 'run-sig',
          workflow_type: 'sticky.signal-tracked',
          lease_owner: 'worker-sticky-1',
          arguments: encodeArguments([]),
          sticky_replay_mode: 'sticky_hit_expected',
          history_events: [e1, waitOpened, sigAfter, sigApplied, actScheduled],
        }),
      );
      server.wake();
      await server.until('/wt-s2/fail');
      assert.equal(runs, 1, 'late workflow_sequence on SignalReceived must reuse warm run');

      // Conflicting workflow_sequence on event 3 drops warm run and replays cold without failing the task.
      server.workflowTasks.push(
        rawWorkflowTask({
          task_id: 'wt-s3',
          workflow_id: 'wf-sig',
          run_id: 'run-sig',
          workflow_type: 'sticky.signal-tracked',
          lease_owner: 'worker-sticky-1',
          arguments: encodeArguments([]),
          sticky_replay_mode: 'sticky_hit_expected',
          history_events: [e1, waitOpened, sigConflict, sigApplied, actScheduled, actDone],
        }),
      );
      server.wake();
      const [complete] = await server.until('/wt-s3/complete');
      assert.equal(runs, 2, 'conflicting workflow_sequence must drop cached run and replay cold');
      const commands = complete?.body['commands'] as Array<Record<string, unknown>>;
      assert.equal(commands[0]?.['type'], 'complete_workflow');
    });
  });
});
