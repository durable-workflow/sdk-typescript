// Signals, conditions, updates, queries, children, side effects, versions and
// continue-as-new, driven through the scripted Server task by task, warm and
// cold, and then replayed from the full history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  ApplicationFailure,
  ChildWorkflowFailure,
  type CommandStep,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  type HistoryEvent,
  replay,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
} from '../../src/index.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

function types(result: ActivationResult | undefined): string[] {
  return commands(result).map((command) => command.type);
}

function sequencesOf(result: ActivationResult | undefined): Array<number | null> {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.sequence);
}

async function replayed(definition: Definition, history: History, input: unknown[] = []): Promise<ActivationResult> {
  const result = await replay(definition, history.events, options({ input }));
  assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
  assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, [], 'a full replay sends nothing new');
  return result;
}

function refusalKind(result: ActivationResult | undefined): string | undefined {
  return result?.outcome === 'refused' ? result.refusal.kind : undefined;
}

const approve = defineSignal<[string]>('approve');
const add = defineSignal<[number]>('add');
const done = defineSignal<[]>('done');
const bump = defineUpdate<[number], number>('bump');
const ready = defineUpdate<[], string>('ready');
const status = defineQuery<[], string>('status');
const work = defineActivity<[string], string>('test.work');
const oldWork = defineActivity<[], string>('test.old');
const newWork = defineActivity<[], string>('test.new');

for (const mode of ['warm', 'cold'] as const) {
  describe(`signals and conditions (${mode})`, () => {
    test('signals that one task applies reach the waits in the order in which they arrived', async () => {
      const definition = defineWorkflow(
        'test.signals-in-order',
        async (ctx) => {
          const order: string[] = [];
          order.push((await ctx.waitForSignal(approve))[0]);
          order.push((await ctx.race({ approve: ctx.waitForSignal(approve), done: ctx.waitForSignal(done) })).key);
          order.push((await ctx.waitForSignal(approve))[0]);
          return order;
        },
        { signals: [approve, done] },
      );
      const three = (h: History): void => {
        h.signal('approve', ['first']);
        h.signal('approve', ['second']);
        h.signal('approve', ['third']);
      };
      const { results, history } = await drive(definition as Definition, [three], options(), mode);
      assert.deepEqual(commands(results.at(-1)).at(-1)?.['result'], ['first', 'approve', 'third']);
      const again = await replayed(definition as Definition, history);
      assert.deepEqual((again as { result?: unknown }).result, ['first', 'approve', 'third']);
    });

    test('a signal that comes right behind the one that decided its race goes to the next wait', async () => {
      const definition = defineWorkflow(
        'test.signals-behind-race',
        async (ctx) => {
          const { key } = await ctx.race({ approve: ctx.waitForSignal(approve), done: ctx.waitForSignal(done) });
          return [key, (await ctx.waitForSignal(approve))[0], (await ctx.waitForSignal(approve))[0]];
        },
        { signals: [approve, done] },
      );
      const burst = (h: History): void => {
        h.signal('done');
        h.signal('approve', ['first']);
        h.signal('approve', ['second']);
      };
      const { results, history } = await drive(definition as Definition, [burst], options(), mode);
      assert.deepEqual(commands(results.at(-1)).at(-1)?.['result'], ['done', 'first', 'second']);
      const again = await replayed(definition as Definition, history);
      assert.deepEqual((again as { result?: unknown }).result, ['done', 'first', 'second']);
    });

    test('a signal wait resolves with the claimed signal; a second wait takes the next one', async () => {
      const definition = defineWorkflow(
        'test.signals',
        async (ctx) => {
          const [first] = await ctx.waitForSignal(approve);
          const [second] = await ctx.waitForSignal(approve);
          return `${first}+${second}`;
        },
        { signals: [approve] },
      );
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.signal('approve', ['alice']), (h) => h.signal('approve', ['bob'])],
        options(),
        mode,
      );
      assert.deepEqual(commands(results[0]), [{ type: 'open_signal_wait', signal_name: 'approve' }]);
      assert.deepEqual(sequencesOf(results[1]), [2]);
      assert.equal(results[2]?.outcome, 'completed');
      assert.equal(results[2]?.outcome === 'completed' ? results[2].result : null, 'alice+bob');
      await replayed(definition as Definition, history);
    });

    test('a signal applied while no wait could take it is kept for the next wait, which sends nothing', async () => {
      const definition = defineWorkflow(
        'test.buffered',
        async (ctx) => {
          await ctx.sleep(10);
          const [who] = await ctx.waitForSignal(approve);
          return who;
        },
        { signals: [approve] },
      );
      const { results, history } = await drive(definition as Definition, [(h) => h.signal('approve', ['early']), (h) => h.fire(1)], options(), mode);
      assert.deepEqual(types(results[1]), []);
      assert.equal(results[1]?.outcome, 'open');
      assert.deepEqual(types(results[2]), ['complete_workflow']);
      assert.equal(results[2]?.outcome === 'completed' ? results[2].result : null, 'early');
      await replayed(definition as Definition, history);
    });

    test('a signal handler changes state; a condition that is still false stays open', async () => {
      const definition = defineWorkflow(
        'test.condition',
        async (ctx) => {
          let total = 0;
          ctx.setSignalHandler(add, (amount) => {
            total += amount;
          });
          const reached = await ctx.condition('total.reached', () => total >= 5, { timeout: 60 });
          return { reached, total };
        },
        { signals: [add] },
      );
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.advance(10).signal('add', [2]), (h) => h.advance(10).signal('add', [3])],
        options(),
        mode,
      );
      assert.deepEqual(commands(results[0]), [
        {
          type: 'open_condition_wait',
          condition_key: 'total.reached',
          condition_definition_fingerprint: 'revision:v1:1',
          timeout_seconds: 60,
        },
      ]);
      assert.deepEqual(commands(results[1]), []);
      assert.deepEqual(commands(results[2])[0], { type: 'resolve_condition_wait', sequence: 1 });
      assert.deepEqual(results[2]?.outcome === 'completed' ? results[2].result : null, { reached: true, total: 5 });
      await replayed(definition as Definition, history);
    });

    test('a condition that times out resolves false', async () => {
      const definition = defineWorkflow('test.condition-timeout', async (ctx) => ctx.condition('never', () => false, { timeout: 30 }));
      const { results, history } = await drive(definition as Definition, [(h) => h.advance(30).conditionTimeout(1)], options(), mode);
      assert.equal(results[1]?.outcome === 'completed' ? results[1].result : null, false);
      await replayed(definition as Definition, history);
    });
  });

  describe(`updates (${mode})`, () => {
    test('a claimed update replies with its result or failure; a reply has no sequence', async () => {
      const definition = defineWorkflow(
        'test.updates',
        async (ctx) => {
          let count = 0;
          ctx.setUpdateHandler(bump, (amount) => {
            if (amount < 0) {
              throw new ApplicationFailure('a bump is positive', { type: 'BadBump', nonRetryable: true });
            }
            if (amount === 0) {
              throw new RangeError();
            }
            count += amount;
            return count;
          });
          await ctx.waitForSignal(done);
          return count;
        },
        { signals: [done], updates: [bump] },
      );
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.update('bump', [2]), (h) => h.update('bump', [-1]), (h) => h.update('bump', [3]), (h) => h.update('bump', [0]), (h) => h.signal('done')],
        options(),
        mode,
      );
      assert.deepEqual(commands(results[1]), [{ type: 'complete_update', update_id: 'update-1', result: 2 }]);
      assert.deepEqual(sequencesOf(results[1]), [null]);
      assert.deepEqual(commands(results[2]), [
        { type: 'fail_update', update_id: 'update-2', message: 'a bump is positive', exception_type: 'BadBump', non_retryable: true },
      ]);
      assert.deepEqual(sequencesOf(results[2]), [null]);
      assert.deepEqual(commands(results[3]), [{ type: 'complete_update', update_id: 'update-3', result: 5 }]);
      assert.deepEqual(sequencesOf(results[3]), [null]);
      // The Server refuses a failure without a message.
      assert.deepEqual(commands(results[4]), [{ type: 'fail_update', update_id: 'update-4', message: 'RangeError was thrown without a message.', exception_type: 'RangeError', non_retryable: false }]);
      assert.equal(results[5]?.outcome === 'completed' ? results[5].result : null, 5);
      await replayed(definition as Definition, history);
    });

    test('a step sent with an update reply takes the next sequence', async () => {
      const definition = defineWorkflow(
        'test.update-batch',
        async (ctx) => {
          ctx.setUpdateHandler(bump, (amount) => {
            void ctx.activity(work, `bumped ${amount}`);
            return amount;
          });
          await ctx.waitForSignal(done);
          await ctx.sleep(1);
          return 'slept';
        },
        { updates: [bump], signals: [done] },
      );
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.update('bump', [1]), (h) => h.signal('done'), (h) => h.fire(3)],
        options(),
        mode,
      );
      assert.deepEqual(types(results[1]), ['complete_update', 'schedule_activity']);
      assert.deepEqual(sequencesOf(results[1]), [null, 2]);
      assert.deepEqual(sequencesOf(results[2]), [3]);
      assert.equal(results[3]?.outcome, 'completed');
      await replayed(definition as Definition, history);
    });

    test('an update that makes an open condition hold resolves it in the same task', async () => {
      const definition = defineWorkflow(
        'test.update-condition',
        async (ctx) => {
          let isReady = false;
          ctx.setUpdateHandler(ready, () => {
            isReady = true;
            return 'ok';
          });
          await ctx.condition('ready', () => isReady);
          return 'done';
        },
        { updates: [ready] },
      );
      const { results, history } = await drive(
        definition as Definition,
        [
          (h) => h.update('ready'),
        ],
        options(),
        mode,
      );
      const accepted = history.events.find((event) => event.event_type === 'UpdateAccepted') as HistoryEvent;
      assert.deepEqual(commands(results[1]), [
        { type: 'complete_update', update_id: accepted.payload['update_id'], result: 'ok' },
        { type: 'resolve_condition_wait', sequence: 1 },
        { type: 'complete_workflow', result: 'done' },
      ]);
      await replayed(definition as Definition, history);
    });
  });

  describe(`children, side effects, versions and continue-as-new (${mode})`, () => {
    test('children start with their options and settle with their result or a ChildWorkflowFailure', async () => {
      const child = defineWorkflow('test.child', async (_ctx, value: number) => value);
      const definition = defineWorkflow('test.parent', async (ctx) => {
        const value = await ctx.child(child, { args: [1], workflowId: 'child-a', parentClosePolicy: 'terminate', taskQueue: 'kids' });
        try {
          await ctx.child('test.child');
          return 'unexpected';
        } catch (error) {
          return { value, failed: error instanceof ChildWorkflowFailure ? `${String(error.failureType)}:${error.message}:${error.childWorkflowId}` : String(error) };
        }
      });
      const { results, history } = await drive(
        definition as Definition,
        [(h) => h.childCompleted(1, 7), (h) => h.childFailed(2, 'boom', 'Boom')],
        options(),
        mode,
      );
      assert.deepEqual(commands(results[0]), [
        { type: 'start_child_workflow', workflow_type: 'test.child', arguments: [1], workflow_id: 'child-a', queue: 'kids', parent_close_policy: 'terminate', cancellation_policy: 'try_cancel' },
      ]);
      assert.deepEqual(results[2]?.outcome === 'completed' ? results[2].result : null, { value: 7, failed: 'Boom:boom:child-2' });
      await replayed(definition as Definition, history);
    });

    test('children can be all-group members', async () => {
      const child = defineWorkflow('test.child', async () => null);
      const definition = defineWorkflow('test.children', async (ctx) => ctx.all([(m) => m.child(child), (m) => m.child(child)]));
      const { results, history } = await drive(definition as Definition, [(h) => h.childCompleted(1, 'a').childCompleted(2, 'b')], options(), mode);
      const [first] = commands(results[0]);
      assert.equal(first?.['parallel_group_id'], 'parallel-children:1:2');
      assert.equal(first?.['parallel_group_kind'], 'child');
      assert.deepEqual(results[1]?.outcome === 'completed' ? results[1].result : null, ['a', 'b']);
      await replayed(definition as Definition, history);
    });

    test('a side effect runs once and replays its recorded value', async () => {
      let calls = 0;
      const definition = defineWorkflow('test.side-effect', async (ctx) => {
        const id = await ctx.sideEffect(() => `id-${++calls}`);
        return ctx.activity(work, id);
      });
      const { results, history } = await drive(definition as Definition, [(h) => h.complete(2, 'worked')], options(), mode);
      assert.deepEqual(commands(results[0]), [
        { type: 'record_side_effect', result: 'id-1' },
        { type: 'schedule_activity', activity_type: 'test.work', arguments: ['id-1'] },
      ]);
      assert.deepEqual(sequencesOf(results[0]), [1, 2]);
      assert.equal(calls, 1);
      await replayed(definition as Definition, history);
      assert.equal(calls, 1);
    });

    test('a side effect with no blocking command goes with the next task', async () => {
      const note = defineSignal<[]>('note');
      const definition = defineWorkflow(
        'test.side-effect-alone',
        async (ctx) => {
          ctx.setSignalHandler(note, () => {
            void ctx.sideEffect(() => 'noted');
          });
          await ctx.sleep(100);
          return 'slept';
        },
        { signals: [note] },
      );
      const { results, history } = await drive(definition as Definition, [(h) => h.signal('note'), (h) => h.fire(1)], options(), mode);
      assert.deepEqual(types(results[1]), []);
      assert.deepEqual(types(results[2]), ['record_side_effect', 'complete_workflow']);
      assert.deepEqual(sequencesOf(results[2]), [2, null]);
      await replayed(definition as Definition, history);
    });

    test('continue-as-new closes the run with the new arguments', async () => {
      const definition = defineWorkflow('test.continue', async (ctx, round: number) => {
        await ctx.sleep(1);
        return ctx.continueAsNew([round + 1], { taskQueue: 'next' });
      });
      const { results, history } = await drive(definition as Definition, [(h) => h.fire(1)], options({ input: [1] }), mode);
      assert.equal(results[1]?.outcome, 'continued');
      assert.deepEqual(commands(results[1]), [{ type: 'continue_as_new', arguments: [2], queue: 'next' }]);
      assert.deepEqual(sequencesOf(results[1]), [2]);
      const final = await replayed(definition as Definition, history, [1]);
      assert.equal(final.outcome, 'continued');
    });
  });
}

describe('versions', () => {
  const definition = defineWorkflow('test.version', async (ctx) => {
    const again = ctx.patched('use-new');
    if (await ctx.patched('use-new')) {
      assert.equal(await again, true);
      return ctx.activity(newWork);
    }
    return ctx.activity(oldWork);
  });

  test('a new run records the marker at the change and takes the new path', async () => {
    const { results, history } = await drive(definition as Definition, [(h) => h.complete(2, 'new')]);
    assert.deepEqual(commands(results[0]), [
      { type: 'record_version_marker', change_id: 'use-new', version: 1, min_supported: -1, max_supported: 1 },
      { type: 'schedule_activity', activity_type: 'test.new', arguments: [] },
    ]);
    await replayed(definition as Definition, history);
  });

  test('history from before the change replays the old path without a marker', async () => {
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'ActivityScheduled', payload: { sequence: 1, activity_type: 'test.old', activity_execution_id: 'a1' } },
      { sequence: 3, event_type: 'ActivityCompleted', payload: { sequence: 1, activity_type: 'test.old', result: 'old' } },
      { sequence: 4, event_type: 'WorkflowCompleted', payload: { output: 'old' } },
    ];
    const result = await replay(definition as Definition, events, options());
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(result.steps, []);
  });

  test('a recorded version outside the supported range is nondeterministic', async () => {
    const narrow = defineWorkflow('test.version-narrow', async (ctx) => {
      await ctx.getVersion('use-new', 2, 3);
      return null;
    });
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'VersionMarkerRecorded', payload: { sequence: 1, change_id: 'use-new', version: 1 } },
    ];
    const result = await replay(narrow as Definition, events, options());
    assert.equal(result.outcome, 'nondeterminism');
  });
});

describe('queries', () => {
  test('a query handler answers from the replayed state', async () => {
    const definition = defineWorkflow(
      'test.query',
      async (ctx) => {
        let state = 'starting';
        ctx.setQueryHandler(status, () => state);
        await ctx.activity(work, 'x');
        state = 'sleeping';
        await ctx.sleep(60);
        return state;
      },
      { queries: [status] },
    );
    const { history } = await drive(definition as Definition, [(h) => h.complete(1, 'ok')]);
    const run = new WorkflowRun(definition as Definition, options());
    try {
      await run.activate(history.events);
      assert.deepEqual(run.query('status'), { found: true, value: 'sleeping' });
      assert.deepEqual(run.query('missing'), { found: false });
    } finally {
      run.dispose();
    }
  });
});

describe('refusals', () => {
  async function first(run: (ctx: Parameters<Definition['run']>[0]) => Promise<unknown>): Promise<ActivationResult> {
    const workflow = new WorkflowRun(defineWorkflow('test.refusal', run) as Definition, options());
    try {
      return await workflow.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    } finally {
      workflow.dispose();
    }
  }

  test('a side effect that returns a promise is refused', async () => {
    const result = await first(async (ctx) => ctx.sideEffect(async () => 1));
    assert.equal(refusalKind(result), 'side_effect_not_synchronous');
  });

  test('an update handler that awaits a durable call is refused', async () => {
    const definition = defineWorkflow(
      'test.update-await',
      async (ctx) => {
        ctx.setUpdateHandler(bump, async (amount) => {
          await ctx.sleep(5);
          return amount;
        });
        await ctx.waitForSignal(done);
      },
      { updates: [bump], signals: [done] },
    );
    const { results } = await drive(definition as Definition, [(h) => h.update('bump', [1])]);
    assert.equal(refusalKind(results[1]), 'update_handler_not_settled');
  });
});

describe('an outcome recorded while the task of a signal or an update runs', () => {
  const flagged = defineWorkflow(
    'test.flagged',
    async (ctx) => {
      let flag = 'unset';
      ctx.setSignalHandler(approve, (by) => {
        flag = by;
      });
      ctx.setUpdateHandler(bump, (amount) => {
        flag = String(amount);
        return amount;
      });
      await ctx.activity(work, 'first');
      return ctx.activity(work, flag);
    },
    { signals: [approve], updates: [bump] },
  );

  for (const kind of ['signal', 'update'] as const) {
    for (const [when, order] of [['before', ['complete', 'record']], ['after', ['record', 'complete']]] as const) {
      test(`the ${kind} counts first when the outcome comes ${when} the end of that task, warm and cold`, async () => {
        const { run, history, claimed } = await leased(kind);
        for (const next of order) {
          if (next === 'complete') {
            history.complete(1, 'ok');
          } else {
            history.record(claimed.steps);
          }
        }
        const warm = await run.activate(history.events, history.handOut());
        const cold = await replay(flagged as Definition, history.events, options());
        assert.deepEqual(commands(warm).map((command) => command.arguments), [['7']]);
        assert.deepEqual(warm.steps, cold.steps);
        run.dispose();
      });
    }
  }

  /** A run whose task for the signal or update ran, and is not recorded yet. */
  async function leased(kind: 'signal' | 'update'): Promise<{ run: WorkflowRun; history: History; claimed: ActivationResult }> {
    const history = new History();
    const run = new WorkflowRun(flagged as Definition, options());
    history.record((await run.activate(history.events)).steps);
    if (kind === 'signal') {
      history.signal('approve', ['7']);
    } else {
      history.update('bump', [7]);
    }
    const claimed = await run.activate(history.events, history.handOut());
    return { run, history, claimed };
  }
});

describe('undeclared signals', () => {
  async function assertRefusedUndeclared(definition: Definition, signal: RegExp): Promise<void> {
    const history = new History();
    const run = new WorkflowRun(definition, options());
    const result = await run.activate(history.events);
    run.dispose();
    assert.equal(refusalKind(result), 'undeclared_signal');
    assert.deepEqual(result.steps, []);
    const message = result.outcome === 'refused' ? result.refusal.message : '';
    assert.match(message, signal);
    assert.match(message, /defineWorkflow/);
  }

  test('waitForSignal refuses an undeclared signal and names the declaration call', async () => {
    const missing = defineWorkflow('test.undeclared.wait', async (ctx) => (await ctx.waitForSignal(approve))[0]);
    await assertRefusedUndeclared(missing as Definition, /approve/);
  });

  test('waitForSignal in a race refuses an undeclared signal before sending any command', async () => {
    const missing = defineWorkflow(
      'test.undeclared.race',
      async (ctx) => ctx.race({ done: ctx.waitForSignal(done), signal: ctx.waitForSignal(approve) }),
      { signals: [done] },
    );
    await assertRefusedUndeclared(missing as Definition, /approve/);
  });

  test('setSignalHandler refuses an undeclared signal and names the declaration call', async () => {
    const missing = defineWorkflow('test.undeclared.handler', async (ctx) => {
      let seen = false;
      ctx.setSignalHandler(approve, () => {
        seen = true;
      });
      await ctx.condition('seen', () => seen);
      return seen;
    });
    await assertRefusedUndeclared(missing as Definition, /approve/);
  });

  // A workflow that handles every error must not take this one for a failure and undo its steps.
  const forms: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
    waitForSignal: (ctx) => ctx.waitForSignal(approve),
    'waitForSignal with a timeout': (ctx) => ctx.waitForSignal(approve, { timeout: 5 }),
    'waitForSignal by name': (ctx) => ctx.waitForSignal('approve'),
    'a wait that is awaited later': async (ctx) => {
      const wait = ctx.waitForSignal(approve);
      await ctx.sideEffect(() => 1);
      return wait;
    },
    race: (ctx) => ctx.race({ child: ctx.child('test.child'), signal: ctx.waitForSignal(approve) }),
    any: (ctx) => ctx.any({ child: ctx.child('test.child'), signal: ctx.waitForSignal(approve) }),
    'a scope': (ctx) => ctx.cancellationScope((scope) => scope.waitForSignal(approve)),
    'a shield': (ctx) => ctx.cancellationShield(() => ctx.waitForSignal(approve)),
    'a race in a scope': (ctx) => ctx.cancellationScope((scope) => scope.race({ child: scope.child('test.child'), signal: scope.waitForSignal(approve) })),
    setSignalHandler: async (ctx) => ctx.setSignalHandler(approve, () => undefined),
    'a handler and a condition': async (ctx) => {
      let approved = false;
      ctx.setSignalHandler(approve, () => {
        approved = true;
      });
      return ctx.condition('approved', () => approved);
    },
  };
  for (const [form, wait] of Object.entries(forms)) {
    test(`handling the error doesn't let the run go on: ${form}`, async () => {
      const seen: string[] = [];
      const definition = defineWorkflow('test.undeclared.handled', async (ctx) => {
        try {
          await wait(ctx);
          seen.push('went on');
        } catch {
          seen.push('caught');
        } finally {
          seen.push('finally');
        }
        await ctx.activity(newWork);
        return 'undone';
      });
      await assertRefusedUndeclared(definition as Definition, /approve/);
      // Setting a handler returns at once, so the code goes on up to its next step, which isn't sent.
      assert.deepEqual(seen, form === 'setSignalHandler' ? ['went on', 'finally'] : []);
    });
  }

  test('setSignalHandler is refused too if the signal came before a worker had registered', async () => {
    const missing = defineWorkflow('test.undeclared.early', async (ctx) => {
      ctx.setSignalHandler(approve, () => undefined);
      await ctx.sleep(1);
    });
    const history = new History();
    history.signal('approve', ['early']);
    const run = new WorkflowRun(missing as Definition, options());
    assert.equal(refusalKind(await run.activate(history.events)), 'undeclared_signal');
    run.dispose();
  });

  test('replaying a run that already recorded a wait for an undeclared signal still completes', async () => {
    const declared = defineWorkflow(
      'test.undeclared.upgrade-wait',
      async (ctx) => (await ctx.waitForSignal(approve))[0],
      { signals: [approve] },
    );
    const { history } = await drive(declared as Definition, [(h) => h.signal('approve', ['ok'])], options(), 'cold');

    // A worker without the signal declaration replays the already-recorded wait cleanly.
    const undeclared = defineWorkflow('test.undeclared.upgrade-wait', async (ctx) => (await ctx.waitForSignal(approve))[0]);
    const result = await replayed(undeclared as Definition, history);
    assert.equal(result.outcome, 'completed');
    assert.equal(result.outcome === 'completed' ? result.result : null, 'ok');
  });

  test('replaying a run whose history already opened steps with setSignalHandler still completes', async () => {
    const makeHandlerWorkflow = (signals?: readonly (typeof approve)[]) =>
      defineWorkflow(
        'test.undeclared.upgrade-handler',
        async (ctx) => {
          let got: string | null = null;
          ctx.setSignalHandler(approve, (value) => {
            got = value;
          });
          await ctx.condition('got', () => got !== null);
          return got;
        },
        signals === undefined ? undefined : { signals },
      );
    const { history } = await drive(makeHandlerWorkflow([approve]) as Definition, [(h) => h.signal('approve', ['ok'])], options(), 'cold');
    const result = await replayed(makeHandlerWorkflow() as Definition, history);
    assert.equal(result.outcome, 'completed');
    assert.equal(result.outcome === 'completed' ? result.result : null, 'ok');
  });
});
