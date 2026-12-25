// Local activities: the worker's route runs the attempts during the task, the
// engine records the report as record_local_activity and workflow code
// continues in the same task; replay settles the call from the recorded
// events without running it. Driven warm and cold through the scripted
// Server, each followed by a cold replay of the full history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  ActivityFailure,
  type CommandStep,
  defineActivity,
  defineSignal,
  defineWorkflow,
  type HistoryEvent,
  type LocalActivityReport,
  type LocalActivityRequest,
  replay,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowRunOptions,
  type WorkflowTaskRoutes,
  withActivityOptions,
  toEnvelope,
} from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const charge = defineActivity<[number], number>('test.charge');
const ship = defineActivity<[number], string>('test.ship');
const note = defineSignal<[string]>('note');
const flaky = defineActivity<[], string>('test.flaky', { retryPolicy: { maxAttempts: 3, backoffSeconds: [1, 2] }, startToCloseTimeout: 10 });

interface LocalRoutes extends WorkflowTaskRoutes {
  requests: LocalActivityRequest[];
}

/** Routes whose local activity route answers with `answer`, after a macrotask, as a real worker would. */
function localRoutes(answer: (request: LocalActivityRequest) => LocalActivityReport | null): LocalRoutes {
  const routes: LocalRoutes = {
    ...stubRoutes(),
    requests: [],
    async runLocalActivity(request) {
      routes.requests.push(request);
      await new Promise((resolve) => setTimeout(resolve, 1));
      return answer(request);
    },
  };
  return routes;
}

function runOptions(routes: WorkflowTaskRoutes, extra: WorkflowRunOptions = {}): WorkflowRunOptions {
  return { routes, ...extra };
}

function completed(result: unknown, attempts = 1): LocalActivityReport {
  const reports: LocalActivityReport['attempts'] = [];
  for (let number = 1; number < attempts; number++) {
    reports.push({ attempt_id: `a${number}`, attempt_number: number, outcome: 'failed', duration_ms: 2, message: 'try again', exception_type: 'Transient', non_retryable: false, retry_reason: 'failure', backoff_seconds: number, heartbeats: [] });
  }
  reports.push({ attempt_id: `a${attempts}`, attempt_number: attempts, outcome: 'completed', duration_ms: 3, heartbeats: [{ elapsed_ms: 1, details: { current: 1 } }] });
  return { outcome: 'completed', attempts: reports, result };
}

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

function sequencesOf(result: ActivationResult | undefined): Array<number | null> {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.sequence);
}

async function replayed(definition: Definition, history: History): Promise<ActivationResult> {
  // No routes: a full replay must never need to run a local activity.
  const result = await replay(definition, history.events);
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'a full replay sends nothing new');
  return result;
}

function refusal(result: ActivationResult | undefined): { kind: string; message: string } | undefined {
  return result?.outcome === 'refused' ? result.refusal : undefined;
}

async function firstTask(definition: Definition, routes: WorkflowTaskRoutes, extra: WorkflowRunOptions = {}): Promise<ActivationResult> {
  const run = new WorkflowRun(definition, runOptions(routes, extra));
  try {
    return await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
  } finally {
    run.dispose();
  }
}

for (const mode of ['warm', 'cold'] as const) {
  describe(`local activities (${mode})`, () => {
    test('runs in the task, records record_local_activity and lets workflow code continue in the same task', async () => {
      const definition = defineWorkflow('test.local.continue', async (ctx) => {
        const charged = await ctx.localActivity(charge, 21);
        const shipped = await ctx.activity(ship, charged);
        return { charged, shipped };
      });
      const routes = localRoutes((request) => completed((request.arguments[0] as number) * 2));
      const { results, history } = await drive(definition as Definition, [(h) => h.complete(2, 'shipped-42')], runOptions(routes), mode);
      assert.equal(routes.requests.length, 1, 'the local activity runs once, never on replay');
      assert.deepEqual(routes.requests[0], { sequence: 1, activity_type: 'test.charge', arguments: [21], start_to_close_timeout: 3600 });
      assert.deepEqual(sequencesOf(results[0]), [1, 2]);
      const [record, schedule] = commands(results[0]);
      assert.deepEqual(record, {
        type: 'record_local_activity',
        activity_type: 'test.charge',
        arguments: [21],
        start_to_close_timeout: 3600,
        ...completed(42),
      });
      assert.deepEqual(schedule, { type: 'schedule_activity', activity_type: 'test.ship', arguments: [42] });
      assert.equal(results[1]?.outcome, 'completed');
      assert.deepEqual(results[1]?.outcome === 'completed' ? results[1].result : null, { charged: 42, shipped: 'shipped-42' });
      const local = history.events.filter((event) => event.payload['sequence'] === 1).map((event) => event.event_type);
      assert.deepEqual(local, ['ActivityScheduled', 'ActivityStarted', 'ActivityHeartbeatRecorded', 'ActivityCompleted']);
      await replayed(definition as Definition, history);
    });

    test('several local activities run one after another in one task, retries and all', async () => {
      const definition = defineWorkflow('test.local.chain', async (ctx) => {
        const first = await ctx.localActivity(flaky);
        const second = await ctx.localActivity(charge, 1);
        await ctx.sleep(5);
        return `${first}:${second}`;
      });
      const routes = localRoutes((request) => (request.activity_type === 'test.flaky' ? completed('ok', 3) : completed(2)));
      const { results, history } = await drive(definition as Definition, [(h) => h.fire(3)], runOptions(routes), mode);
      assert.equal(routes.requests.length, 2);
      assert.deepEqual(routes.requests[0], {
        sequence: 1,
        activity_type: 'test.flaky',
        arguments: [],
        start_to_close_timeout: 10,
        retry_policy: { max_attempts: 3, backoff_seconds: [1, 2] },
      });
      assert.deepEqual(sequencesOf(results[0]), [1, 2, 3]);
      assert.deepEqual(commands(results[0]).map((command) => command.type), ['record_local_activity', 'record_local_activity', 'start_timer']);
      assert.equal((commands(results[0])[0]?.['attempts'] as unknown[]).length, 3);
      assert.ok(history.events.some((event) => event.event_type === 'ActivityRetryScheduled'));
      assert.deepEqual(results[1]?.outcome === 'completed' ? results[1].result : null, 'ok:2');
      await replayed(definition as Definition, history);
    });

    test('a failure and a timeout reject with the same ActivityFailure live and on replay', async () => {
      const observed: unknown[] = [];
      const definition = defineWorkflow('test.local.failures', async (ctx) => {
        const outcomes: unknown[] = [];
        for (const amount of [1, 2]) {
          try {
            await ctx.localActivity(charge, amount);
          } catch (error) {
            assert.ok(error instanceof ActivityFailure);
            outcomes.push({ message: error.message, type: error.failureType, nonRetryable: error.nonRetryable, timeout: error.timeoutKind, activity: error.activityType });
          }
        }
        observed.push(outcomes);
        await ctx.sleep(1);
        return outcomes;
      });
      const routes = localRoutes((request) =>
        request.arguments[0] === 1
          ? {
              outcome: 'failed',
              attempts: [{ attempt_id: 'f1', attempt_number: 1, outcome: 'failed', duration_ms: 1, message: ' declined\n', exception_type: 'CardDeclined', non_retryable: true, heartbeats: [] }],
              message: ' declined\n',
              exception_type: 'CardDeclined',
              non_retryable: true,
              failure_details: toEnvelope(null),
            }
          : {
              outcome: 'timed_out',
              attempts: [{ attempt_id: 't1', attempt_number: 1, outcome: 'timed_out', duration_ms: 1000, message: 'local activity exceeded its start-to-close timeout', exception_type: 'LocalActivityTimeout', non_retryable: false, timeout_kind: 'start_to_close', heartbeats: [] }],
              message: 'local activity exceeded its start-to-close timeout',
              exception_type: 'LocalActivityTimeout',
              non_retryable: false,
              timeout_kind: 'start_to_close',
            },
      );
      const { results, history } = await drive(definition as Definition, [(h) => h.fire(3)], runOptions(routes), mode);
      const expected = [
        { message: 'declined', type: 'CardDeclined', nonRetryable: true, timeout: null, activity: 'test.charge' },
        { message: 'local activity exceeded its start-to-close timeout', type: 'LocalActivityTimeout', nonRetryable: false, timeout: 'start_to_close', activity: 'test.charge' },
      ];
      assert.deepEqual(observed[0], expected);
      const [failed, timedOut] = commands(results[0]);
      assert.equal(failed?.['message'], 'declined', 'the message is trimmed as Native records it');
      assert.deepEqual(failed?.['failure_details'], toEnvelope(null));
      assert.equal(timedOut?.['timeout_kind'], 'start_to_close');
      assert.equal(timedOut?.['failure_details'], undefined);
      assert.deepEqual(results[1]?.outcome === 'completed' ? results[1].result : null, expected);
      const replay = await replayed(definition as Definition, history);
      assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, expected);
      assert.deepEqual(observed.at(-1), expected);
    });

    test('a local activity after a signal runs in the signal task', async () => {
      const definition = defineWorkflow('test.local.signal', async (ctx) => {
        const [amount] = await ctx.waitForSignal('charge');
        return ctx.localActivity(charge, amount as number);
      });
      const routes = localRoutes((request) => completed((request.arguments[0] as number) + 1));
      const { results, history } = await drive(definition as Definition, [(h) => h.signal('charge', [9])], runOptions(routes), mode);
      assert.equal(routes.requests.length, 1);
      assert.deepEqual(commands(results[1]).map((command) => command.type), ['record_local_activity', 'complete_workflow']);
      assert.deepEqual(sequencesOf(results[1]), [2, null]);
      assert.equal(results[1]?.outcome === 'completed' ? results[1].result : null, 10);
      await replayed(definition as Definition, history);
    });

    // A replay settles a side effect at its call and a local activity at its
    // recorded end, so the first run has to do the same.
    for (const [name, both, expected] of [
      ['in Promise.all', (branches) => Promise.all(branches.map((branch) => branch())), ['side effect', 'version', 'charged']],
      ['in Promise.race', async ([charged, other]) => void (await Promise.race([charged(), other()])), ['side effect']],
    ] as Array<[string, (branches: [() => Promise<unknown>, () => Promise<unknown>]) => Promise<unknown>, string[]]>) {
      test(`a local activity beside a side effect ends after it: ${name}`, async () => {
        const definition = defineWorkflow('test.local.beside', async (ctx) => {
          const order: string[] = [];
          await both([
            async () => {
              await ctx.localActivity(charge, 1);
              order.push('charged');
            },
            async () => {
              await ctx.sideEffect(() => 1);
              order.push('side effect');
              if (name === 'in Promise.all') {
                await ctx.getVersion('later', 0, 1);
                order.push('version');
              }
            },
          ]);
          return order.slice();
        });
        const routes = localRoutes((request) => completed(request.arguments[0]));
        const { results, history } = await drive(definition as Definition, [], runOptions(routes), mode);
        assert.equal(routes.requests.length, 1);
        assert.deepEqual(results[0]?.outcome === 'completed' ? results[0].result : results[0], expected);
        const replay = await replayed(definition as Definition, history);
        assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, expected);
      });
    }

    for (const first of ['charged', 'ready'] as const) {
      test(`a local activity and a condition that is already true end in the order they were called: ${first} first`, async () => {
        const definition = defineWorkflow('test.local.true', async (ctx) => {
          const order: string[] = [];
          const branches = {
            charged: () => ctx.localActivity(charge, 1).then(() => order.push('charged')),
            ready: () => ctx.condition('ready', () => true).then(() => order.push('ready')),
          };
          await Promise.all([branches[first](), branches[first === 'ready' ? 'charged' : 'ready']()]);
          return order;
        });
        const routes = localRoutes((request) => completed(request.arguments[0]));
        const { results, history } = await drive(definition as Definition, [], runOptions(routes), mode);
        const expected = first === 'ready' ? ['ready', 'charged'] : ['charged', 'ready'];
        assert.deepEqual(results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: unknown }).result : results.at(-1), expected);
        const replay = await replayed(definition as Definition, history);
        assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, expected);
      });
    }

    test('a local activity has run before the checkpoint of a scope that opens behind it, also with a signal on hand', async () => {
      const definition = defineWorkflow('test.local.checkpoint', async (ctx) => {
        const order: string[] = [];
        ctx.setSignalHandler(note, (text) => {
          order.push(text);
        });
        await ctx.activity(ship, 1);
        const charged = ctx.localActivity(charge, 1);
        await ctx.cancellationScope((scope) => scope.sideEffect(() => 1));
        order.push('scope');
        order.push(`charged ${await charged}`);
        return order;
      });
      const routes = localRoutes((request) => completed(request.arguments[0]));
      const sent: unknown[] = [];
      const { checkpoint } = routes;
      routes.checkpoint = async (request) => {
        sent.push(...request.commands.map((command) => [command.type, command['outcome']]));
        return checkpoint?.(request) as never;
      };
      const { results, history } = await drive(definition as Definition, [(h) => h.complete(1, 'one').signal('note', ['noted'])], runOptions(routes), mode);
      assert.deepEqual(sent, [['record_local_activity', 'completed']]);
      const live = results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: string[] }).result : results.at(-1);
      assert.deepEqual(live, ['noted', 'scope', 'charged 1']);
      const replay = await replayed(definition as Definition, history);
      assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, live);
    });

    test('a local activity runs after the update of its task', async () => {
      const definition = defineWorkflow('test.local.update', async (ctx) => {
        const order: string[] = [];
        ctx.setUpdateHandler('note', (text: string) => {
          order.push(text);
          return null;
        });
        await ctx.activity(ship, 1);
        await ctx.localActivity(charge, 1);
        order.push('charged');
        await ctx.sleep(1);
        return order;
      });
      const routes = localRoutes((request) => completed(request.arguments[0]));
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.complete(1, 'one').update('note', ['noted']), (h) => h.fire(Number(h.events.findLast((event) => event.event_type === 'TimerScheduled')?.payload['sequence']))],
        runOptions(routes),
        mode,
      );
      const expected = ['noted', 'charged'];
      assert.deepEqual(results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: unknown }).result : null, expected);
      const replay = await replayed(definition as Definition, history);
      assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, expected);
    });

    test('a local activity runs after the signal of its task, also when a child was cancelled meanwhile', async () => {
      const definition = defineWorkflow('test.local.child', async (ctx) => {
        const order: string[] = [];
        ctx.setSignalHandler(note, (text) => {
          order.push(text);
        });
        const child = ctx.child('test.kid', { args: [] });
        await ctx.activity(ship, 1);
        await ctx.localActivity(charge, 1);
        order.push('charged');
        await child.catch(() => order.push('child cancelled'));
        await ctx.sleep(1);
        return order;
      });
      const routes = localRoutes((request) => completed(request.arguments[0]));
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.complete(2, 'one').add('ChildRunCancelled', { sequence: 1, child_status: 'cancelled' }).signal('note', ['noted']), (h) => h.fire(4)],
        runOptions(routes),
        mode,
      );
      const live = results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: string[] }).result : null;
      assert.deepEqual(live, ['noted', 'charged', 'child cancelled']);
      const replay = await replayed(definition as Definition, history);
      assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, live);
    });

    // The Server records what a task applies before the local activities the
    // task ran, so workflow code has to see them in that order too.
    test('a local activity runs after the signal of its task is applied', async () => {
      const definition = defineWorkflow('test.local.order', async (ctx) => {
        const order: string[] = [];
        ctx.setSignalHandler(note, (text) => {
          order.push(text);
        });
        await ctx.activity(ship, 1);
        await ctx.localActivity(charge, 1);
        order.push('charged');
        await ctx.sleep(1);
        return order;
      });
      const routes = localRoutes((request) => completed(request.arguments[0]));
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.complete(1, 'one').signal('note', ['noted']), (h) => h.fire(3)],
        runOptions(routes),
        mode,
      );
      const expected = ['noted', 'charged'];
      assert.equal(routes.requests.length, 1);
      assert.deepEqual(results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: unknown }).result : null, expected);
      const replay = await replayed(definition as Definition, history);
      assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, expected);
    });
  });
}

describe('local activity replay', () => {
  test('replay settles from history and never calls the route', async () => {
    const definition = defineWorkflow('test.local.replay', async (ctx) => ctx.localActivity(charge, 3));
    const routes = localRoutes(() => completed(6));
    const { history } = await drive(definition as Definition, [], runOptions(routes));
    assert.equal(routes.requests.length, 1);
    const again = localRoutes(() => {
      throw new Error('replay ran the local activity');
    });
    const result = await replay(definition as Definition, history.events, runOptions(again));
    assert.equal(result.outcome, 'completed');
    assert.equal(result.outcome === 'completed' ? result.result : null, 6);
    assert.equal(again.requests.length, 0);
  });

  test('a recorded result passes through decodePayload, live and on replay', async () => {
    const definition = defineWorkflow('test.local.decode', async (ctx) => ctx.localActivity(charge, 3));
    const decodePayload = (payload: unknown): unknown => (payload !== null && typeof payload === 'object' && 'wrapped' in payload ? payload.wrapped : payload);
    const routes = localRoutes(() => completed({ wrapped: 6 }));
    const { results, history } = await drive(definition as Definition, [], runOptions(routes, { decodePayload }));
    assert.equal(results[0]?.outcome === 'completed' ? results[0].result : null, 6);
    const result = await replay(definition as Definition, history.events, { decodePayload });
    assert.equal(result.outcome === 'completed' ? result.result : null, 6);
  });

  test('a remote activity where history records a local one is nondeterministic, and the other way round', async () => {
    const local = defineWorkflow('test.local.swap', async (ctx) => ctx.localActivity(charge, 1));
    const remote = defineWorkflow('test.local.swap', async (ctx) => ctx.activity(charge, 1));
    const { history: localHistory } = await drive(local as Definition, [], runOptions(localRoutes(() => completed(2))));
    const swapped = await replay(remote as Definition, localHistory.events, runOptions(localRoutes(() => completed(2))));
    assert.equal(swapped.outcome, 'nondeterminism');
    assert.match(swapped.outcome === 'nondeterminism' ? swapped.nondeterminism.message : '', /local activity test\.charge/);

    const { history: remoteHistory } = await drive(remote as Definition, [(h) => h.complete(1, 2)], runOptions(localRoutes(() => completed(2))));
    const routes = localRoutes(() => completed(2));
    const back = await replay(local as Definition, remoteHistory.events, runOptions(routes));
    assert.equal(back.outcome, 'nondeterminism');
    assert.equal(back.outcome === 'nondeterminism' ? back.nondeterminism.at_sequence : null, 1);
    assert.equal(routes.requests.length, 0);
  });

  test('a changed activity type is nondeterministic', async () => {
    const before = defineWorkflow('test.local.changed', async (ctx) => ctx.localActivity(charge, 1));
    const after = defineWorkflow('test.local.changed', async (ctx) => ctx.localActivity(ship, 1));
    const { history } = await drive(before as Definition, [], runOptions(localRoutes(() => completed(2))));
    const result = await replay(after as Definition, history.events, runOptions(localRoutes(() => completed('x'))));
    assert.equal(result.outcome, 'nondeterminism');
    assert.equal(result.outcome === 'nondeterminism' ? result.nondeterminism.recorded_event_type : null, 'ActivityScheduled');
  });

  test('a recorded local activity without its outcome is refused: it was started through the prepared routes', async () => {
    const definition = defineWorkflow('test.local.started', async (ctx) => ctx.localActivity(charge, 1));
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'test.charge', execution_mode: 'local', local_activity: true } },
      { sequence: 3, event_type: 'ActivityStarted', payload: { sequence: 1, activity_type: 'test.charge', execution_mode: 'local', local_activity: true } },
    ];
    const routes = localRoutes(() => completed(2));
    const result = await new WorkflowRun(definition as Definition, runOptions(routes)).activate(events);
    assert.equal(refusal(result)?.kind, 'unsupported_history_event');
    assert.equal(routes.requests.length, 0, 'the started attempt is not run again here');
  });

  test('without the route (a query task) a local activity at the frontier stays pending and nothing is sent', async () => {
    const definition = defineWorkflow('test.local.query', async (ctx) => {
      let state = 'before';
      ctx.setQueryHandler('state', () => state);
      await ctx.localActivity(charge, 1);
      state = 'after';
    });
    const run = new WorkflowRun(definition as Definition);
    try {
      const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      assert.deepEqual(result, { outcome: 'open', steps: [] });
      assert.deepEqual(run.query('state'), { found: true, value: 'before' });
    } finally {
      run.dispose();
    }
  });
});

for (const cancelled of ['run', 'scope'] as const) {
  test(`in a cleanup that another worker takes over, a local activity runs after the signals of that task: the ${cancelled} was cancelled`, async () => {
    const definition = defineWorkflow('test.local.cleanup', async (ctx) => {
      try {
        await (cancelled === 'run'
          ? ctx.sleep(600)
          : ctx.cancellationScope(async (scope) => {
              ctx.setSignalHandler('stop', () => scope.cancel('stop'));
              await scope.sleep(600);
            }));
      } catch {
        const charged = await ctx.localActivity(charge, 1);
        return [charged, await ctx.waitForSignal(note, { timeout: 5 })];
      }
      return 'not cancelled';
    }) as Definition;
    // The first worker delivers the cancellation, and is lost before the activity ends.
    const { history } = await drive(definition, cancelled === 'run' ? [(h) => h.requestRunCancellation('stop')] : [(h) => void h.signal('stop'), () => undefined], runOptions(localRoutes(() => null)));
    history.events.length = history.events.findIndex(({ event_type }) => event_type === (cancelled === 'run' ? 'CooperativeCancellationDelivered' : 'CancellationScopeDelivered')) + 1;
    assert.notEqual(history.events.length, 0);
    history.signal('note', ['now']);
    history.handOut();
    const run = new WorkflowRun(definition, runOptions(localRoutes(() => completed(2))));
    const result = await run.activate(history.events);
    run.dispose();
    assert.deepEqual(result.outcome === 'completed' ? result.result : result, [2, ['now']]);
    assert.deepEqual(commands(result).map(({ type }) => type), ['record_local_activity', 'complete_workflow']);
  });
}

describe('refused local activity shapes', () => {
  const cases: Array<[string, (ctx: Parameters<Parameters<typeof defineWorkflow>[1]>[0]) => Promise<unknown>, string, RegExp]> = [
    ['in a cancellation scope', (ctx) => ctx.cancellationScope((scope) => scope.localActivity(charge, 1)), 'unsupported_operation', /cancellation scope.*ordinary activity there: scope\.activity\(/],
    ['as an all-group member', (ctx) => ctx.all([ctx.localActivity(charge, 1), ctx.activity(charge, 2)]), 'unsupported_group_member', /local activity/],
    ['as a race member', (ctx) => ctx.race({ a: ctx.localActivity(charge, 1), b: ctx.sleep(5) }), 'unsupported_group_member', /local activity/],
    ['with a task queue', (ctx) => ctx.localActivity(withActivityOptions(charge, { taskQueue: 'elsewhere' }), 1), 'unsupported_operation', /task queue/],
    ['with a schedule-to-start timeout', (ctx) => ctx.localActivity(withActivityOptions(charge, { scheduleToStartTimeout: 5 }), 1), 'unsupported_operation', /schedule-to-start/],
    ['with cancellation policy abandon', (ctx) => ctx.localActivity(withActivityOptions(charge, { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 }), 1), 'unsupported_operation', /abandon/],
    ['with more than 100 attempts', (ctx) => ctx.localActivity(withActivityOptions(charge, { retryPolicy: { maxAttempts: 101 } }), 1), 'unsupported_operation', /at most 100/],
    ['with more backoff entries than retries', (ctx) => ctx.localActivity(withActivityOptions(charge, { retryPolicy: { maxAttempts: 2, backoffSeconds: [1, 2] } }), 1), 'unsupported_operation', /backoff entries/],
    ['with a backoff past a day', (ctx) => ctx.localActivity(withActivityOptions(charge, { retryPolicy: { maxAttempts: 2, backoffSeconds: [86_401] } }), 1), 'unsupported_operation', /86400/],
    ['with repeated non-retryable types', (ctx) => ctx.localActivity(withActivityOptions(charge, { retryPolicy: { maxAttempts: 2, nonRetryableErrorTypes: ['A', 'A'] } }), 1), 'unsupported_operation', /repeat/],
    ['with schedule-to-close shorter than start-to-close', (ctx) => ctx.localActivity(withActivityOptions(charge, { startToCloseTimeout: 10, scheduleToCloseTimeout: 5 }), 1), 'unsupported_operation', /shorter/],
    ['with a heartbeat timeout past start-to-close', (ctx) => ctx.localActivity(withActivityOptions(charge, { startToCloseTimeout: 10, heartbeatTimeout: 20 }), 1), 'unsupported_operation', /heartbeat timeout/],
  ];
  for (const [name, body, kind, message] of cases) {
    test(`${name} is refused before anything runs or is sent`, async () => {
      const routes = localRoutes(() => completed(1));
      const result = await firstTask(defineWorkflow(`test.local.refused.${name}`, async (ctx) => body(ctx)) as Definition, routes);
      assert.equal(refusal(result)?.kind, kind, JSON.stringify(result));
      assert.match(refusal(result)?.message ?? '', message);
      assert.equal(routes.requests.length, 0);
    });
  }

  test('a scope opened after a local activity in the same task checkpoints its result first', async () => {
    const routes = localRoutes(() => completed(1));
    const definition = defineWorkflow('test.local.then-scope', async (ctx) => {
      await ctx.localActivity(charge, 1);
      return ctx.cancellationScope(() => ctx.sleep(1));
    });
    const result = await firstTask(definition as Definition, routes);
    assert.equal(result.outcome, 'open', JSON.stringify(result));
    const [checkpoint, open, timer] = result.steps;
    assert.ok(checkpoint?.kind === 'route' && checkpoint.route === 'cancellation-scopes/checkpoint' && 'commands' in checkpoint);
    assert.deepEqual(checkpoint.commands.map(({ command }) => command.type), ['record_local_activity']);
    assert.ok(open?.kind === 'route' && open.route === 'cancellation-scopes/open');
    assert.equal(timer?.kind === 'command' ? timer.command.type : null, 'start_timer');
    assert.equal(routes.requests.length, 1);
  });

  test('explicit timeouts replace the default and are sent with the report', async () => {
    const routes = localRoutes(() => completed(1));
    const definition = defineWorkflow('test.local.timeouts', async (ctx) =>
      ctx.localActivity(withActivityOptions(charge, { heartbeatTimeout: 2, scheduleToCloseTimeout: 30, retryPolicy: { maxAttempts: 2, nonRetryableErrorTypes: ['Fatal'] } }), 1),
    );
    const result = await firstTask(definition as Definition, routes);
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(routes.requests[0], {
      sequence: 1,
      activity_type: 'test.charge',
      arguments: [1],
      schedule_to_close_timeout: 30,
      heartbeat_timeout: 2,
      retry_policy: { max_attempts: 2, non_retryable_error_types: ['Fatal'] },
    });
  });

  test('a malformed route report fails the task instead of being sent', async () => {
    const routes: LocalRoutes = { ...stubRoutes(), requests: [], runLocalActivity: async () => ({ outcome: 'completed', attempts: [] }) };
    const run = new WorkflowRun(defineWorkflow('test.local.malformed', async (ctx) => ctx.localActivity(charge, 1)) as Definition, runOptions(routes));
    await assert.rejects(run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]), /without an outcome and its attempts/);
    assert.equal(run.disposed, true);
  });
});

for (const mode of ['warm', 'cold'] as const) {
  // A replay applies the signals first. The scope's cancellation doesn't end a local activity, so it is no reason to run it earlier.
  test(`a local activity after a cancelled scope runs after the signals of its task (${mode})`, async () => {
    const definition = defineWorkflow('test.local.after-scope', async (ctx) => {
      const order: string[] = [];
      await ctx.cancellationScope(async (scope) => {
        scope.cancel('enough');
        await ctx.cancellationScope(() => ctx.localActivity(charge, 1));
        ctx.setSignalHandler(note, (text) => {
          order.push(text);
        });
        order.push('charged');
        await scope.sleep(5).catch(() => order.push('cancelled'));
      });
      return order;
    });
    const { results, history } = await drive(definition as Definition, [(h) => h.signal('note', ['noted'])], runOptions(localRoutes((request) => completed(request.arguments[0]))), mode);
    const live = results.at(-1)?.outcome === 'completed' ? (results.at(-1) as { result: string[] }).result : results.at(-1);
    const replay = await replayed(definition as Definition, history);
    assert.deepEqual(replay.outcome === 'completed' ? replay.result : null, live);
  });
}

describe('the cancellation of a run at a local activity', () => {
  /** What a task sends: the types of its steps, with the activity that a step names. */
  const sent = (result: ActivationResult | undefined): string[] =>
    (result?.steps ?? []).map((step) =>
      step.kind === 'command' ? [step.sequence, step.command.type, step.command['activity_type']].filter(Boolean).join(' ') : 'call_kind' in step ? `${step.sequence} ${step.route} ${step.call_kind}` : step.route,
    );
  const cleansUp = (body: (ctx: WorkflowContext) => PromiseLike<unknown>) =>
    defineWorkflow('test.local.cancelled', async (ctx) => {
      try {
        await body(ctx);
      } catch (error) {
        await ctx.activity(ship, 1);
        throw error;
      }
    }) as Definition;
  const never = (): never => {
    throw new Error('the activity ran');
  };

  for (const mode of ['warm', 'cold'] as const) {
    test(`a cancellation that is already there is delivered at the call, and the activity does not run (${mode})`, async () => {
      const definition = cleansUp((ctx) => ctx.localActivity(charge, 1));
      const { results, history } = await drive(definition, [(h) => h.complete(2, 'shipped')], runOptions(localRoutes(never)), mode, (h) => h.requestRunCancellation());
      assert.deepEqual(sent(results[0]), ['1 deliver-cancellation local_activity', '2 schedule_activity test.ship']);
      assert.equal(results[1]?.outcome, 'failed');
      assert.equal((await replay(definition, history.events)).outcome, 'failed');
    });

    test(`the steps before the call are sent first (${mode})`, async () => {
      const definition = cleansUp(async (ctx) => {
        await ctx.sideEffect(() => 1);
        await ctx.localActivity(charge, 1);
      });
      const { results } = await drive(definition, [() => undefined], runOptions(localRoutes(never)), mode, (h) => h.requestRunCancellation());
      assert.deepEqual(sent(results[0]), ['1 record_side_effect']);
      assert.deepEqual(sent(results[1]), ['2 deliver-cancellation local_activity', '3 schedule_activity test.ship']);
    });
  }

  const twice = cleansUp(async (ctx) => {
    await ctx.localActivity(charge, 1);
    await ctx.localActivity(charge, 2);
  });

  test('a cancellation that arrives while the activity runs ends the task behind the outcome, and is delivered at the next call', async () => {
    const routes = localRoutes(() => ({ ...completed(5), cancelled: true }));
    const { results } = await drive(twice, [(h) => h.requestRunCancellation()], runOptions(routes), 'cold');
    assert.deepEqual(sent(results[0]), ['1 record_local_activity test.charge']);
    assert.equal(commands(results[0])[0]?.['cancelled'], undefined);
    assert.deepEqual(sent(results[1]), ['2 deliver-cancellation local_activity', '3 schedule_activity test.ship']);
    assert.equal(routes.requests.length, 1);
  });

  test('an activity that stopped for it leaves the steps before it, and is not sent', async () => {
    const routes = localRoutes((request) => (request.sequence === 1 ? completed(5) : null));
    const { results } = await drive(twice, [(h) => h.requestRunCancellation()], runOptions(routes), 'cold');
    assert.deepEqual(sent(results[0]), ['1 record_local_activity test.charge']);
    assert.deepEqual(sent(results[1]), ['2 deliver-cancellation local_activity', '3 schedule_activity test.ship']);
  });

  test('an activity in a shield runs, also when the cancellation is already there', async () => {
    const routes = localRoutes(() => completed(5));
    const definition = cleansUp(async (ctx) => {
      await ctx.cancellationShield(() => ctx.localActivity(charge, 1));
      await ctx.sleep(1);
    });
    const { results } = await drive(definition, [() => undefined], runOptions(routes), 'warm', (h) => h.requestRunCancellation());
    assert.equal(routes.requests[0]?.shielded, true);
    assert.deepEqual(sent(results[0]), ['1 record_local_activity test.charge']);
    assert.deepEqual(sent(results[1]), ['2 deliver-cancellation timer', '3 schedule_activity test.ship']);
  });
});

describe('a local activity beside another wait, in a run that is cancelled', () => {
  const kid = defineWorkflow('test.kid', async () => null);
  const more = defineSignal<[string]>('more');
  const branch = (run: () => Promise<unknown>): Promise<unknown> => run();
  type Case = { run: (ctx: WorkflowContext, order: unknown[]) => Promise<unknown>; script: Array<(history: History) => void>; before?: (history: History) => unknown; ran?: number };
  const cases: Record<string, Case> = {
    'ends before a race behind it whose condition is true': {
      run: async (ctx, order) => {
        await ctx.sleep(1);
        await Promise.all([
          ctx.localActivity(charge, 1).then(() => order.push('charged')),
          branch(async () => {
            await ctx.race({ open: ctx.condition('open', () => true), late: ctx.sleep(60) });
            order.push('open');
          }),
        ]);
      },
      script: [(history) => history.fire(1).requestRunCancellation()],
    },
    'ends before a condition that is true only after its call': {
      run: async (ctx, order) => {
        let notes = 0;
        ctx.setSignalHandler(more, () => void notes++);
        await ctx.sleep(1);
        await ctx.sideEffect(() => 0);
        await ctx.waitForSignal(note);
        await Promise.all([
          branch(async () => {
            await ctx.race({ late: ctx.child(kid), noted: ctx.condition('noted', () => notes > 0) });
            order.push('noted');
          }),
          ctx.localActivity(charge, 1).then(() => order.push('charged')),
        ]);
      },
      script: [
        (history) => history.fire(1).requestRunCancellation(),
        (history) => history.signal('note', ['noted']),
        (history) => history.signal('more', ['more']),
      ],
    },
    'waits for a condition that an earlier task found true': {
      run: async (ctx) => {
        await ctx.activity(ship, 1);
        await ctx.condition('open', () => true);
        await Promise.all([ctx.sleep(1), ctx.localActivity(charge, 1), ctx.sideEffect(() => 1)]);
      },
      script: [(history) => history.complete(1, 'shipped').requestRunCancellation(), () => undefined],
    },
    'ends behind conditions that were true before it ran': {
      run: async (ctx, order) => {
        await ctx.sleep(1);
        await Promise.all([
          ctx.all([ctx.condition('clean', () => true), ctx.condition('dry', () => true)]).then(() => order.push('clean')),
          ctx.localActivity(charge, 1).then(() => order.push('charged')),
        ]);
      },
      script: [(history) => history.fire(1)],
    },
    'runs if a step behind it is sent, also in the task after its call': {
      run: async (ctx) => {
        await ctx.sideEffect(() => 0);
        await ctx.waitForSignal(note);
        await Promise.all([
          branch(async () => {
            await ctx.sideEffect(() => 1);
            await ctx.patched('later');
          }),
          ctx.activity(ship, 1),
          ctx.localActivity(charge, 1),
        ]);
      },
      before: (history) => history.requestRunCancellation(),
      script: [(history) => history.signal('note', ['noted']), () => undefined],
    },
    'gives its number to the next step if it never ran': {
      run: async (ctx, order) => {
        const cleanUp = async (): Promise<void> => {
          await ctx.all([ctx.condition('clean', () => true), ctx.condition('dry', () => true)]);
          order.push('clean');
        };
        await Promise.all([ctx.sleep(1), branch(async () => ctx.localActivity(charge, (await ctx.waitForSignal(note)).length))]).catch(cleanUp);
      },
      script: [
        (history) => {
          history.requestRunCancellation();
          history.signal('note', ['noted']);
        },
        () => undefined,
      ],
      ran: 0,
    },
    'waits for the delivery, while a race beside it goes on from a signal': {
      run: async (ctx, order) => {
        await ctx.sleep(1);
        await Promise.all([
          branch(async () => {
            await ctx.race({ noted: ctx.waitForSignal(note), late: ctx.all([ctx.child(kid), ctx.child(kid)]) });
            order.push(await ctx.sideEffect(() => 'noted'));
          }),
          ctx.localActivity(charge, 1),
        ]);
      },
      script: [
        (history) => {
          history.fire(1).requestRunCancellation();
          history.signal('note', ['noted']);
        },
      ],
      ran: 0,
    },
    'waits in a shield for the signals of its task': {
      run: async (ctx, order) => {
        ctx.setSignalHandler(note, (text) => void order.push(text));
        await ctx
          .cancellationScope(async (outer) => {
            await outer.activity(ship, 1);
            outer.cancel('enough');
            await ctx.cancellationShield(() =>
              ctx.cancellationScope(async (inner) => {
                inner.cancel('enough');
                await ctx.cancellationShield(() => ctx.localActivity(charge, 1));
                order.push('charged');
              }),
            );
          })
          .catch(() => undefined);
      },
      script: [
        (history) => history.complete(2, 'shipped'),
        (history) => {
          history.requestRunCancellation();
          history.signal('note', ['noted']);
        },
      ],
    },
  };
  for (const [name, { run, script, before, ran = 1 }] of Object.entries(cases)) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name} (${mode})`, async () => {
        const saw: unknown[][] = [];
        const definition = defineWorkflow('test.local.beside', async (ctx) => {
          const order: unknown[] = [];
          saw.push(order);
          try {
            await run(ctx, order);
          } catch (error) {
            order.push((error as Error).name);
            await ctx.activity(ship, 2);
          }
          return order;
        }) as Definition;
        const { results, history } = await drive(definition, script, runOptions(localRoutes((request) => completed(request.arguments[0]))), mode, before);
        assert.deepEqual(results.filter(({ outcome }) => outcome !== 'open' && outcome !== 'completed'), []);
        const locals = results.flatMap(commands).filter(({ type }) => type === 'record_local_activity');
        assert.deepEqual(locals.map((command) => command['outcome']), Array(ran).fill('completed'));
        const live = saw.at(-1);
        assert.ok(['open', 'completed'].includes((await replay(definition, history.events)).outcome));
        assert.deepEqual(saw.at(-1), live);
      });
    }
  }

  for (const mode of ['warm', 'cold'] as const) {
    test(`runs after a scope beside it is opened (${mode})`, async () => {
      const saw: unknown[][] = [];
      const definition = defineWorkflow('test.local.scope', async (ctx) => {
        const order: unknown[] = [];
        saw.push(order);
        const cancelled = async (scope: { cancel(reason: string): void }): Promise<void> => {
          scope.cancel('enough');
          await ctx.cancellationShield(async () => undefined);
        };
        await ctx.cancellationScope(cancelled);
        await Promise.all([ctx.localActivity(charge, 1).then(() => order.push('charged')), ctx.cancellationScope(cancelled).then(() => order.push('opened'))]);
        return order;
      }) as Definition;
      const { results, history } = await drive(definition, [() => undefined], runOptions(localRoutes(() => completed(5))), mode);
      assert.deepEqual(results.map(({ outcome }) => outcome), ['open', 'completed']);
      const live = saw.at(-1);
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
      assert.deepEqual(saw.at(-1), live);
    });

    test(`ends before what finished while it ran, if the task goes on from a condition (${mode})`, async () => {
      let history = null as History | null;
      const saw: unknown[][] = [];
      const routes = localRoutes(() => {
        history?.childCompleted(1, 'done');
        return completed(5);
      });
      const definition = defineWorkflow('test.local.during', async (ctx) => {
        const order: unknown[] = [];
        saw.push(order);
        await Promise.all([
          ctx.child(kid).then(async () => order.push(await ctx.sideEffect(() => 'child'))),
          branch(async () => {
            await ctx.activity(ship, 1);
            const charged = ctx.localActivity(charge, 1);
            await ctx.condition('open', () => true);
            order.push(await charged, await ctx.activity(ship, 2));
          }),
        ]);
        return order;
      }) as Definition;
      const script: Array<(history: History) => void> = [(history) => history.complete(2, 'shipped'), (history) => history.complete(5, 'again')];
      const { results, history: recorded } = await drive(definition, script, runOptions(routes), mode, (created) => void (history = created));
      assert.deepEqual(results.map(({ outcome }) => outcome), ['open', 'open', 'completed']);
      const live = saw.at(-1);
      assert.equal((await replay(definition, recorded.events)).outcome, 'completed');
      assert.deepEqual(saw.at(-1), live);
    });

    test(`is refused beside a wait in another scope, also in a run that is cancelled (${mode})`, async () => {
      const definition = defineWorkflow('test.local.scopes', async (ctx) => {
        await ctx.sleep(1);
        await ctx.sideEffect(() => 0);
        await ctx.waitForSignal(note);
        await Promise.all([ctx.cancellationScope((scope) => scope.activity(ship, 1)), ctx.localActivity(charge, 1)]);
      }) as Definition;
      const { results } = await drive(definition, [(history) => history.fire(1).requestRunCancellation(), (history) => history.signal('note', ['noted']), () => undefined], runOptions(localRoutes(() => completed(5))), mode);
      const last = results.at(-1);
      assert.match(last?.outcome === 'refused' ? last.refusal.message : '', /test\.ship and local activity test\.charge at once .* Await local activity test\.charge on its own/);
    });

    test(`is refused beside an activity that lost a race (${mode})`, async () => {
      const routes = localRoutes(() => completed(5));
      const definition = defineWorkflow('test.local.loser', async (ctx) => {
        const shipped = ctx.activity(ship, 1);
        await ctx.race({ shipped, late: ctx.sleep(1) });
        await Promise.all([shipped, ctx.localActivity(charge, 1)]);
      }) as Definition;
      const { results } = await drive(definition, [(history) => history.fire(2).resolve(2)], runOptions(routes), mode);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'refused' && last.refusal.kind, 'ungrouped_concurrent_await');
      assert.match(last?.outcome === 'refused' ? last.refusal.message : '', /test\.ship and local activity test\.charge at once .* Await local activity test\.charge on its own/);
      assert.equal(routes.requests.length, 0);
    });
  }
});
