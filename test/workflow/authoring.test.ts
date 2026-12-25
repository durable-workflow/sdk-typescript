import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  type ActivationResult,
  CancelledError,
  CodecError,
  decodePayload,
  encodePayload,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  type HistoryEvent,
  replay,
  RunCache,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowRunOptions,
} from '../../src/index.ts';
import { drive, History, options } from './support.ts';

const a = defineActivity<[], string>('test.a');
const b = defineActivity<[], string>('test.b');
const c = defineActivity<[], string>('test.c');
const started: HistoryEvent[] = [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }];

function workflow(run: (ctx: WorkflowContext) => Promise<unknown>, name = 'test.workflow') {
  return defineWorkflow(name, run) as WorkflowDefinition<readonly unknown[], unknown>;
}

async function firstTask(run: (ctx: WorkflowContext) => Promise<unknown>, extra: WorkflowRunOptions = {}) {
  const instance = new WorkflowRun(workflow(run), options(extra));
  try {
    return await instance.activate(started);
  } finally {
    instance.dispose();
  }
}

function refusal(result: ActivationResult): string {
  assert.equal(result.outcome, 'refused', JSON.stringify(result));
  assert.deepEqual(result.steps, []);
  return result.outcome === 'refused' ? result.refusal.kind : '';
}

function sequences(steps: Step[]): Array<[string, number | null]> {
  return steps.map((step) => [
    step.kind === 'command' ? `${step.command.type}:${String(step.command['activity_type'] ?? step.command['delay_seconds'] ?? '')}` : step.route,
    'sequence' in step ? step.sequence : null,
  ]);
}

describe('explicit identities', () => {
  test('a retry policy sends only what it names, and no policy sends none', async () => {
    const policies = [undefined, {}, { backoffSeconds: [5] }, { backoffSeconds: [] }, { maxAttempts: 1 }];
    const { steps } = await firstTask((ctx) => ctx.all(policies.map((retryPolicy) => ctx.activity(defineActivity<[], string>('test.a', retryPolicy === undefined ? {} : { retryPolicy })))));
    assert.deepEqual(steps.map((step) => (step.kind === 'command' ? step.command['retry_policy'] : null)), [undefined, {}, { backoff_seconds: [5] }, { backoff_seconds: [] }, { max_attempts: 1 }]);
  });

  test('wire names are the strings authors pass, never Function.name', () => {
    const definition = defineWorkflow('orders.fulfil', async function minifiedName() {
      return null;
    });
    assert.equal(definition.name, 'orders.fulfil');
    assert.equal(defineActivity('orders.charge').name, 'orders.charge');
    assert.equal(defineSignal('orders.cancelled').name, 'orders.cancelled');
    assert.equal(defineQuery('orders.status').name, 'orders.status');
    assert.equal(defineUpdate('orders.address').name, 'orders.address');
  });

  test('a missing or malformed wire name is refused', () => {
    assert.throws(() => defineWorkflow((async () => null) as never, async () => null), /explicit string wire name/);
    assert.throws(() => defineActivity(undefined as never), /explicit string wire name/);
    assert.throws(() => defineActivity(''), /1 to 255/);
    assert.throws(() => defineActivity(' padded'), /whitespace/);
    assert.throws(() => defineActivity('line\nbreak'), /control/);
    assert.throws(() => defineActivity('\ud800'), /well-formed/);
    assert.throws(() => defineWorkflow('ok', undefined as never), /workflow function/);
  });

  test('a condition wait needs an explicit key; one that already holds ends at once', async () => {
    const result = await firstTask(async (ctx) => {
      const held = await ctx.condition('orders.ready', () => true);
      return held;
    });
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(
      result.steps.map((step) => (step.kind === 'command' ? step.command.type : step.route)),
      ['open_condition_wait', 'resolve_condition_wait', 'complete_workflow'],
    );
    await assert.rejects(
      firstTask(async (ctx) => {
        await ctx.condition(undefined as never, () => true);
      }).then((outcome) => {
        if (outcome.outcome === 'failed') {
          throw new Error(outcome.failure.message);
        }
      }),
      /explicit string wire name/,
    );
  });
});

describe('ordering rules', () => {
  test('slots follow call order; a group takes its slot when the combinator is called', async () => {
    const result = await firstTask(async (ctx) => {
      const before = ctx.activity(c);
      const group = ctx.all([ctx.activity(a), ctx.activity(b)]);
      const after = ctx.sleep(5);
      await group;
      await before;
      await after;
    });
    assert.deepEqual(sequences(result.steps), [
      ['schedule_activity:test.c', 1],
      ['schedule_activity:test.a', 2],
      ['schedule_activity:test.b', 3],
      ['start_timer:5', 4],
    ]);
  });

  test('members created before non-durable awaits join the group at its position', async () => {
    const result = await firstTask(async (ctx) => {
      const first = ctx.activity(a);
      await null;
      await Promise.resolve();
      const second = ctx.activity(b);
      await ctx.all([second, first]);
    });
    assert.deepEqual(sequences(result.steps), [
      ['schedule_activity:test.b', 1],
      ['schedule_activity:test.a', 2],
    ]);
    const command = (result.steps[1] as { command: Record<string, unknown> }).command;
    assert.equal(command['parallel_group_index'], 1);
  });

  test('member sequences follow position, not the order branches reach their calls', async () => {
    for (const [slow, fast] of [[9, 0], [0, 9], [3, 3]] as const) {
      const result = await firstTask(async (ctx) => {
        const hops = async (count: number) => {
          for (let hop = 0; hop < count; hop++) {
            await null;
          }
        };
        await ctx.all([
          async (m) => {
            await hops(slow);
            return m.activity(a);
          },
          async (m) => {
            await hops(fast);
            return m.activity(b);
          },
        ]);
      });
      assert.deepEqual(sequences(result.steps), [
        ['schedule_activity:test.a', 1],
        ['schedule_activity:test.b', 2],
      ]);
    }
  });

  test('pre-created durable promises awaited one at a time stay ungrouped and allowed', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        const first = ctx.activity(a);
        const second = ctx.activity(b);
        return [await first, await second];
      }),
      [(history) => history.complete(2, 'B').complete(1, 'A')],
    );
    assert.deepEqual(sequences((results[0] as ActivationResult).steps), [
      ['schedule_activity:test.a', 1],
      ['schedule_activity:test.b', 2],
    ]);
    const last = results.at(-1) as ActivationResult;
    assert.equal(last.outcome, 'completed');
    assert.deepEqual(last.outcome === 'completed' ? last.result : null, ['A', 'B']);
  });

  test('negative control: without the macrotask quiescence wait, a branch member misses its group', async () => {
    const result = await firstTask(
      async (ctx) => {
        await ctx.all([
          async (m) => {
            for (let hop = 0; hop < 20; hop++) {
              await null;
            }
            return m.activity(a);
          },
          ctx.activity(b),
        ]);
      },
      { scheduler: (callback) => queueMicrotask(callback) },
    );
    assert.equal(refusal(result), 'group_member_not_ready');
  });
});

describe('refusals before any step', () => {
  test('native Promise.all, race, any and allSettled over conditions are refused', async () => {
    for (const combine of [
      (ps: PromiseLike<unknown>[]) => Promise.all(ps),
      (ps: PromiseLike<unknown>[]) => Promise.race(ps),
      (ps: PromiseLike<unknown>[]) => Promise.any(ps),
      (ps: PromiseLike<unknown>[]) => Promise.allSettled(ps),
    ]) {
      const result = await firstTask(async (ctx) => {
        await combine([ctx.condition('ready', () => false), ctx.activity(b)]);
      });
      assert.equal(refusal(result), 'ungrouped_concurrent_await');
    }
  });

  test('the refusal says what to write instead', async () => {
    const local = defineActivity<[], string>('test.local', { startToCloseTimeout: 5 });
    const remote = defineSignal<[]>('test.remote');
    const say = async (body: (ctx: WorkflowContext) => Promise<unknown>): Promise<string> => {
      const result = await firstTask(body);
      assert.equal(refusal(result), 'ungrouped_concurrent_await');
      return result.outcome === 'refused' ? result.refusal.message : '';
    };
    const older = await firstTask((ctx) => Promise.all([ctx.activity(a), ctx.activity(b)]), { missing: ['awaited_steps'] });
    assert.equal(refusal(older), 'unsupported_capability');
    assert.match(older.outcome === 'refused' ? older.refusal.message : '', /Use ctx\.all, ctx\.allSettled, ctx\.race or ctx\.any/);
    assert.match(await say((ctx) => Promise.all([ctx.activity(a), ctx.condition('ready', () => false)])), /Use ctx\.all, ctx\.allSettled, ctx\.race or ctx\.any for a condition/);
    // The combinators refuse these, so the advice is not to use one.
    const alone: Array<[string, (ctx: WorkflowContext) => PromiseLike<unknown>]> = [
      ['local activity test.local', (ctx) => ctx.localActivity(local)],
      ['signal test.remote to workflow order-1', (ctx) => ctx.signalExternalWorkflow('order-1', remote)],
    ];
    for (const [label, call] of alone) {
      for (const both of [(ctx: WorkflowContext) => [ctx.condition('ready', () => false), call(ctx)], (ctx: WorkflowContext) => [ctx.activity(a), call(ctx)], (ctx: WorkflowContext) => [call(ctx), ctx.activity(a)]]) {
        const message = await say((ctx) => Promise.all(both(ctx)));
        assert.ok(message.includes(`Await ${label} on its own, before or after the other steps`), message);
        assert.doesNotMatch(message, /Use ctx\.all/);
      }
    }
  });

  test('a child workflow that nobody waits for: .catch() is a wait, .ignore() is not', async () => {
    const child = defineWorkflow('test.child', async () => 'done') as WorkflowDefinition<readonly unknown[], unknown>;
    const waits = await firstTask(async (ctx) => {
      ctx.child(child).catch(() => undefined);
      await ctx.sleep(60);
    }, { missing: ['awaited_steps'] });
    assert.equal(refusal(waits), 'unsupported_capability');
    assert.match(waits.outcome === 'refused' ? waits.refusal.message : '', /A \.then\(\) or \.catch\(\) on a step counts as waiting for it: .* call \.ignore\(\) instead/);

    const unhandled: unknown[] = [];
    const note = (reason: unknown): void => void unhandled.push(reason);
    process.on('unhandledRejection', note);
    try {
      for (const mode of ['warm', 'cold'] as const) {
        const started = workflow(async (ctx) => {
          ctx.child(child).ignore();
          await ctx.sleep(60);
          return 'slept';
        }, 'test.starts-child');
        const { results, history } = await drive(started, [(h) => h.childFailed(1, 'no', 'Refused'), (h) => h.fire(2)], options(), mode);
        assert.deepEqual(results[0]?.steps.map((step) => step.kind === 'command' && step.command.type), ['start_child_workflow', 'start_timer']);
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' && last.result, 'slept');
        assert.equal(((await replay(started, history.events)) as { result?: unknown }).result, 'slept');
      }
      await new Promise((resolve) => setTimeout(resolve, 20));
    } finally {
      process.off('unhandledRejection', note);
    }
    assert.deepEqual(unhandled, []);
  });

  test('a race outside selection_member_pairs is refused with the capability named', async () => {
    const result = await firstTask(async (ctx) => {
      await ctx.race({ left: ctx.activity(a), right: ctx.activity(b) });
    });
    assert.equal(result.outcome, 'refused');
    if (result.outcome === 'refused') {
      assert.equal(result.refusal.kind, 'unsupported_selection_shape');
    }
    const threeWay = await firstTask(async (ctx) => {
      await ctx.race([
        ['x', ctx.activity(a)],
        ['y', ctx.sleep(1)],
        ['z', ctx.sleep(2)],
      ]);
    });
    assert.equal(refusal(threeWay), 'unsupported_selection_shape');
  });

  test('combinator members must be fresh, single-call and in the same scope', async () => {
    assert.equal(
      refusal(
        await firstTask(async (ctx) => {
          const early = ctx.activity(a);
          await ctx.all([early, early]);
        }),
      ),
      'group_member_already_started',
    );
    assert.equal(
      refusal(
        await firstTask(async (ctx) => {
          await ctx.all([
            async (m) => {
              m.activity(a);
              return m.activity(b);
            },
            ctx.activity(c),
          ]);
        }),
      ),
      'group_member_extra_call',
    );
    assert.equal(
      refusal(
        await firstTask(async (ctx) => {
          await ctx.all([async () => 'no durable call', ctx.activity(c)]);
        }),
      ),
      'group_member_not_ready',
    );
    assert.equal(
      refusal(
        await firstTask(async (ctx) => {
          await ctx.all([Promise.resolve('native') as never, ctx.activity(c)]);
        }),
      ),
      'unsupported_group_member',
    );
    assert.equal(
      refusal(
        await firstTask(async (ctx) => {
          const outer = ctx.activity(a);
          await ctx.cancellationScope(async (scope) => {
            await scope.all([outer, scope.activity(b)]);
          });
        }),
      ),
      'group_member_scope_mismatch',
    );
  });

  test('a member that was already sent cannot join a later group', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        const early = ctx.activity(a);
        await ctx.sleep(1);
        await ctx.all([early, ctx.activity(b)]);
      }),
      [(history) => history.fire(2)],
    );
    const second = results[1] as ActivationResult;
    assert.equal(refusal(second), 'group_member_already_started');
  });

  test('a durable call made outside a workflow task halts the run instead of escaping', async () => {
    let escaped: Promise<unknown> | undefined;
    const run = new WorkflowRun(
      workflow(async (ctx) => {
        await ctx.sleep(1);
        escaped = (async () => {
          await new Promise((resolve) => setTimeout(resolve, 5));
          return ctx.activity(a);
        })();
        await ctx.sleep(2);
      }),
      options(),
    );
    const history = new History();
    try {
      const first = await run.activate(history.events);
      history.record(first.steps).fire(1);
      const second = await run.activate(history.events);
      assert.equal(second.outcome, 'open');
      await new Promise((resolve) => setTimeout(resolve, 20));
      history.record(second.steps).fire(2);
      const third = await run.activate(history.events);
      assert.equal(refusal(third), 'operation_outside_activation');
      assert.ok(escaped !== undefined);
    } finally {
      run.dispose();
    }
  });
});

describe('replay checks', () => {
  test('a changed activity type is a nondeterminism error at its sequence', async () => {
    const history = new History();
    history.record([
      { kind: 'command', sequence: 1, command: { type: 'schedule_activity', activity_type: 'test.a', arguments: [] } },
    ]);
    const run = new WorkflowRun(
      workflow(async (ctx) => ctx.activity(b)),
      options(),
    );
    const result = await run.activate(history.events);
    run.dispose();
    assert.equal(result.outcome, 'nondeterminism');
    if (result.outcome === 'nondeterminism') {
      assert.equal(result.nondeterminism.at_sequence, 1);
      assert.equal(result.nondeterminism.recorded_event_type, 'ActivityScheduled');
    }
  });

  test('history that records a step the workflow no longer makes is a nondeterminism error', async () => {
    const history = new History();
    history.record([
      { kind: 'command', sequence: 1, command: { type: 'start_timer', delay_seconds: 1 } },
    ]);
    history.fire(1);
    history.record([
      { kind: 'command', sequence: 2, command: { type: 'schedule_activity', activity_type: 'test.a', arguments: [] } },
    ]);
    const run = new WorkflowRun(
      workflow(async (ctx) => {
        await ctx.sleep(1);
        return 'done early';
      }),
      options(),
    );
    const result = await run.activate(history.events);
    run.dispose();
    assert.equal(result.outcome, 'nondeterminism');
  });

  test('cold and warm processing of the same tasks send the same steps', async () => {
    const definition = workflow(async (ctx) => {
      const s = await ctx.race({ work: ctx.activity(a), tick: ctx.sleep(5) });
      await s.cancelLosers();
      const [x, y] = await ctx.all([ctx.activity(b), ctx.activity(c)]);
      return { winner: s.key, x, y };
    });
    const script = [
      (history: History) => history.fire(2).resolve(2),
      (history: History) => history.cancelActivity(1).complete(4, 'Y').complete(3, 'X'),
    ];
    const warm = await drive(definition, script, options(), 'warm');
    const cold = await drive(definition, script, options(), 'cold');
    assert.deepEqual(
      warm.results.map((result) => result.steps),
      cold.results.map((result) => result.steps),
    );
    const last = warm.results.at(-1) as ActivationResult;
    assert.deepEqual(last.outcome === 'completed' ? last.result : null, { winner: 'tick', x: 'X', y: 'Y' });
  });

  test('cancelLosers() leaves no trace when the loser ended while the task ran', async () => {
    const definition = workflow(async (ctx) => {
      const s = await ctx.race({ work: ctx.activity(a), tick: ctx.sleep(5) });
      await s.cancelLosers();
      const x = await ctx.activity(b);
      await ctx.sleep(1);
      return { winner: s.key, x };
    });
    const during: Array<[2 | 1, (history: History) => unknown, (history: History) => unknown]> = [
      [1, (history) => history.complete(1, 'done').resolve(1), (history) => history.fire(2)],
      [2, (history) => history.fire(2).resolve(2), (history) => history.complete(1, 'late')],
      [2, (history) => history.fire(2).resolve(2), (history) => history.fail(1, 'late')],
    ];
    for (const mode of ['warm', 'cold'] as const) {
      for (const [winner, won, meanwhile] of during) {
        const { results, history } = await drive(
          definition,
          [
            (h) => {
              won(h);
              h.meanwhile = meanwhile;
            },
            (h) => h.complete(3, 'X'),
            (h) => h.fire(4),
          ],
          options(),
          mode,
        );
        assert.ok(!history.events.some((event) => event.event_type === 'SelectionOperationCancelled'));
        const last = results.at(-1) as ActivationResult;
        assert.deepEqual(last.outcome === 'completed' ? last.result : last, { winner: winner === 1 ? 'work' : 'tick', x: 'X' });
      }
    }
  });

  test('a loser that is still open needs its recorded cancellation', async () => {
    const script = [(history: History) => history.complete(1, 'done').resolve(1), (history: History) => history.complete(3, 'X')];
    const race = (cancel: boolean) =>
      workflow(async (ctx) => {
        const s = await ctx.race({ work: ctx.activity(a), tick: ctx.sleep(5) });
        if (cancel) {
          await s.cancelLosers();
        }
        return ctx.activity(b);
      });
    const { history } = await drive(race(false), script);
    const replayed = new WorkflowRun(race(true), options());
    assert.equal((await replayed.activate(history.events)).outcome, 'nondeterminism');
    replayed.dispose();
  });
});

describe('outcomes', () => {
  test('an uncaught error fails the workflow with fail_workflow', async () => {
    const result = await firstTask(async () => {
      throw new TypeError('bad input');
    });
    assert.equal(result.outcome, 'failed');
    assert.deepEqual(result.steps, [
      { kind: 'command', sequence: null, command: { type: 'fail_workflow', message: 'bad input', exception_type: 'TypeError' } },
    ]);
  });

  // The Server refuses a failure without a message, and the task would repeat without an end.
  test('an error without a message fails the workflow and names its type', async () => {
    for (const [thrown, message, type] of [
      [new Error(), 'Error was thrown without a message.', 'Error'],
      [new RangeError('  \n'), 'RangeError was thrown without a message.', 'RangeError'],
      ['', 'Error was thrown without a message.', 'Error'],
      [new ApplicationFailure('', { type: 'NoCredit' }), 'NoCredit was thrown without a message.', 'NoCredit'],
    ] as const) {
      const result = await firstTask(async () => {
        throw thrown;
      });
      const command = result.steps[0]?.kind === 'command' ? result.steps[0].command : undefined;
      assert.deepEqual([command?.type, command?.['message'], command?.['exception_type']], ['fail_workflow', message, type]);
    }
  });

  test('a workflow returning nothing completes with null', async () => {
    const result = await firstTask(async () => undefined);
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(result.steps, [{ kind: 'command', sequence: null, command: { type: 'complete_workflow', result: null } }]);
  });

  test('any() rejects with an AggregateError in member order when both members fail', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        try {
          await ctx.any({ work: ctx.activity(a), tick: ctx.sleep(5) });
        } catch (error) {
          assert.ok(error instanceof AggregateError);
          return (error.errors as Error[]).map((member) => member.name);
        }
        return null;
      }),
      [(history) => history.fail(1, 'work failed').resolve(1, 'failed').cancelTimer(2)],
    );
    const last = results.at(-1) as ActivationResult;
    assert.deepEqual(last.outcome === 'completed' ? last.result : null, ['ActivityFailure', 'CancelledError']);
  });

  test('cancelLosers() before the selection resolves is a usage error', async () => {
    const result = await firstTask(async (ctx) => {
      const s = ctx.race({ work: ctx.activity(a), tick: ctx.sleep(5) });
      s.catch(() => {});
      try {
        s.cancelLosers();
      } catch (error) {
        return (error as Error).message;
      }
      return 'no error';
    });
    assert.equal(result.outcome, 'completed');
    assert.match(String(result.outcome === 'completed' ? result.result : ''), /resolved selection/);
  });

  test('calls inside a delivered scope are cancelled without a step', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        let late: unknown;
        await ctx
          .cancellationScope(async (scope) => {
            const pending = scope.sleep(60);
            scope.cancel('stop');
            try {
              await pending;
            } catch {
              late = await scope.activity(a).then(
                () => 'started',
                (error: unknown) => (error instanceof CancelledError ? 'cancelled' : 'other'),
              );
            }
          })
          .catch(() => undefined);
        return late;
      }),
      // Native fences the timer during the delivery; nothing settles it before.
      [() => undefined],
    );
    const steps = results.flatMap((result) => result.steps);
    assert.deepEqual(
      steps.map((step) => (step.kind === 'route' ? step.route : step.command.type)),
      // The timer was called before cancel(), so it takes the earlier slot.
      ['cancellation-scopes/open', 'start_timer', 'request_scope_cancellation', 'cancellation-scopes/deliver', 'complete_workflow'],
    );
    const last = results.at(-1) as ActivationResult;
    assert.equal(last.outcome === 'completed' ? last.result : null, 'cancelled');
  });

  test('a delivery that reaches a group await is delivered at the parallel boundary', async () => {
    const { results } = await drive(
      workflow(async (ctx) => {
        return ctx.cancellationScope(async (scope) => {
          const group = scope.all([scope.activity(a), scope.activity(b)]);
          scope.cancel('stop');
          return group.then(
            () => 'completed',
            (error: unknown) => (error instanceof CancelledError ? `cancelled:${String(error.reason)}` : 'other'),
          );
        });
      }),
      [() => undefined],
    );
    const delivery = results[1]?.steps[0];
    assert.deepEqual(delivery, { kind: 'route', route: 'cancellation-scopes/deliver', scope_id: 'scope-1', sequence: 2, call_kind: 'parallel', sequence_span: 2 });
    const last = results.at(-1) as ActivationResult;
    assert.equal(last.outcome === 'completed' ? last.result : null, 'cancelled:stop');
  });
});

describe('payload codec', () => {
  const value = defineActivity<[], unknown>('test.value');
  const definition = workflow(async (ctx) => ctx.activity(value));

  async function complete(result: string, decode: (payload: unknown) => unknown) {
    const run = new WorkflowRun(definition, options({ decodePayload: decode }));
    const history = new History();
    history.record((await run.activate(history.events)).steps).complete(1, result);
    return { run, outcome: run.activate(history.events) };
  }

  test('activity results recorded as Avro Value payloads are decoded before workflow code sees them', async () => {
    const blob = encodePayload({ id: 42, tags: ['a', 'b'], nested: { ok: true } });
    const { run, outcome } = await complete(blob, (payload) => decodePayload(payload as string));
    const result = await outcome;
    run.dispose();
    assert.equal(result.outcome, 'completed');
    assert.deepEqual(result.outcome === 'completed' ? result.result : null, { id: 42, tags: ['a', 'b'], nested: { ok: true } });
  });

  test('an unsafe integer fails the task and discards the run; bigint mode decodes it', async () => {
    const blob = encodePayload({ n: 2n ** 60n });
    const refused = await complete(blob, (payload) => decodePayload(payload as string));
    await assert.rejects(refused.outcome, (error: unknown) => error instanceof CodecError && error.code === 'unsafe_integer');
    assert.equal(refused.run.disposed, true);
    const wide = await complete(blob, (payload) => decodePayload(payload as string, { longs: 'bigint' }));
    const result = await wide.outcome;
    wide.run.dispose();
    assert.deepEqual(result.outcome === 'completed' ? result.result : null, { n: 2n ** 60n });
  });
});

describe('run lifecycle', () => {
  test('a disposed run refuses further tasks', async () => {
    const run = new WorkflowRun(workflow(async (ctx) => ctx.activity(a)), options());
    await run.activate(started);
    run.dispose();
    await assert.rejects(run.activate(started), /disposed/);
  });

  test('aborting the worker signal disposes the run', async () => {
    const controller = new AbortController();
    const run = new WorkflowRun(workflow(async (ctx) => ctx.activity(a)), options({ signal: controller.signal }));
    await run.activate(started);
    controller.abort();
    assert.equal(run.disposed, true);
  });

  test('the sticky cache disposes what it evicts and never keeps a closed run', async () => {
    const cache = new RunCache(1);
    const first = new WorkflowRun(workflow(async (ctx) => ctx.activity(a)), options());
    const second = new WorkflowRun(workflow(async (ctx) => ctx.activity(a)), options());
    await first.activate(started);
    await second.activate(started);
    cache.set('first', first);
    cache.set('second', second);
    assert.equal(first.disposed, true);
    assert.equal(cache.size, 1);
    assert.equal(cache.take('second'), second);
    const done = new WorkflowRun(workflow(async () => 'done'), options());
    const history = new History();
    const result = await done.activate(history.events);
    history.record(result.steps);
    await done.activate(history.events);
    assert.equal(done.closed, true);
    cache.set('done', done);
    assert.equal(cache.size, 0);
    assert.equal(done.disposed, true);
  });
});
