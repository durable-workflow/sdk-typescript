// Steps that a workflow awaits at once without a combinator of the SDK, for
// example with Promise.all. Each is recorded by itself, and the workflow sees
// their outcomes one by one in the order of history.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineServiceOperation, defineSignal, defineWorkflow, type HistoryEvent, replay, type ScopeContext, type Step, type WorkflowContext, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { prng, stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const work = defineActivity<[string], string>('work');
const kid = defineWorkflow('kid', async () => 'kid');
const charge = defineServiceOperation<[], string>('billing', 'invoices', 'charge');
const go = defineSignal<[number]>('go');
const note = defineSignal<[number]>('note');
type Body = (ctx: WorkflowContext) => Promise<unknown>;
const workflow = (body: Body) => defineWorkflow('test.plain-steps', body, { signals: [go, note] });
const both = (ctx: WorkflowContext): [PromiseLike<string>, PromiseLike<string>] => [ctx.activity(work, 'a'), ctx.activity(work, 'b')];

const sent = ({ steps }: ActivationResult): string[] =>
  steps.map((step) => (step.kind === 'route' ? `${step.route} ${'sequence' in step ? step.sequence : ''}` : step.kind === 'command' ? `${step.command.type} ${step.sequence ?? step.command['sequence'] ?? ''}`.trim() : 'other'));
const ends = (result: ActivationResult | undefined): unknown => (result?.outcome === 'completed' ? result.result : result);

describe('Steps that a workflow awaits at once', () => {
  const combined: Array<[name: string, body: Body, inOrder: unknown, reversed: unknown]> = [
    ['Promise.all', (ctx) => Promise.all(both(ctx)), ['A', 'B'], ['A', 'B']],
    ['Promise.allSettled', async (ctx) => (await Promise.allSettled(both(ctx))).map(({ status }) => status), ['fulfilled', 'fulfilled'], ['fulfilled', 'fulfilled']],
    ['Promise.race', async (ctx) => { const steps = both(ctx); return [await Promise.race(steps), await steps[0], await steps[1]]; }, ['A', 'A', 'B'], ['B', 'A', 'B']],
    ['Promise.any', async (ctx) => { const steps = both(ctx); return [await Promise.any(steps), await steps[0], await steps[1]]; }, ['A', 'A', 'B'], ['B', 'A', 'B']],
  ];
  for (const [name, body, inOrder, reversed] of combined) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name}, ${mode}: the result follows the order of history`, async () => {
        for (const [first, second, expected] of [[1, 2, inOrder], [2, 1, reversed]] as const) {
          const outcome = (sequence: number) => (history: History) => history.complete(sequence, sequence === 1 ? 'A' : 'B');
          const { results, history } = await drive(workflow(body), [outcome(first), outcome(second)], undefined, mode);
          assert.deepEqual(sent(results[0] as ActivationResult), ['schedule_activity 1', 'schedule_activity 2']);
          assert.equal(results[0]?.steps.some((step) => step.kind === 'command' && 'parallel_group_id' in step.command), false);
          assert.deepEqual(ends(results.at(-1)), expected);
          assert.deepEqual(ends(await replay(workflow(body), history.events)), expected);
        }
      });
    }
  }

  test('each branch goes on by itself, and its next step takes the next number', async () => {
    const body: Body = async (ctx) => {
      const branch = async (name: string): Promise<string> => `${await ctx.activity(work, name)} then ${await ctx.activity(work, `${name}2`)}`;
      return await Promise.all([branch('a'), branch('b')]);
    };
    const { results, history } = await drive(workflow(body), [(h) => h.complete(2, 'B'), (h) => h.complete(1, 'A'), (h) => h.complete(3, 'B2').complete(4, 'A2')]);
    assert.deepEqual(results.map(sent), [['schedule_activity 1', 'schedule_activity 2'], ['schedule_activity 3'], ['schedule_activity 4'], ['complete_workflow']]);
    assert.deepEqual(ends(await replay(workflow(body), history.events)), ['A then A2', 'B then B2']);
  });

  test('timers, children, signals, groups and races can be awaited beside each other', async () => {
    const body: Body = async (ctx) => {
      const [, child, signal, group, race] = await Promise.all([
        ctx.sleep(5),
        ctx.child(kid),
        ctx.waitForSignal(go),
        ctx.all([ctx.activity(work, 'a'), ctx.activity(work, 'b')]),
        ctx.race({ work: ctx.activity(work, 'c'), timeout: ctx.sleep(60) }),
      ]);
      return [child, signal, group, race.key];
    };
    const { results, history } = await drive(workflow(body), [
      (h) => h.fire(1).childCompleted(2, 'kid').complete(4, 'A'),
      (h) => h.signal('go', [7]),
      (h) => h.complete(5, 'B').complete(6, 'C').resolve(6),
    ]);
    assert.deepEqual(ends(results.at(-1)), ['kid', [7], ['A', 'B'], 'work']);
    assert.deepEqual(ends(await replay(workflow(body), history.events)), ['kid', [7], ['A', 'B'], 'work']);
  });

  test('a run that a worker with 0.7.0 refused goes on', async () => {
    const body: Body = async (ctx) => {
      await ctx.activity(work, 'first');
      return await Promise.all(both(ctx));
    };
    const events: HistoryEvent[] = new History().record((await drive(workflow(body), [])).results[0]?.steps as Step[]).complete(1, 'first').events;
    assert.deepEqual(sent(await replay(workflow(body), events)), ['schedule_activity 2', 'schedule_activity 3']);
  });

  test('a Server without the cancellation of every wait gets no such steps', async () => {
    const run = new WorkflowRun(workflow((ctx) => Promise.all(both(ctx))), options({ missing: ['awaited_steps'] }));
    const result = await run.activate(new History().events);
    run.dispose();
    assert.equal(result.outcome, 'refused');
    assert.deepEqual(result.steps, []);
    const { kind, message, capability } = (result as Extract<ActivationResult, { outcome: 'refused' }>).refusal;
    assert.deepEqual([kind, capability], ['unsupported_capability', 'awaited_steps']);
    assert.match(message, /Promise\.all.*needs Server 3\.79\.0 or later.*ctx\.all/);
  });

  const alone: Array<[name: string, body: Body, instead: RegExp]> = [
    ['conditions', (ctx) => Promise.all([ctx.condition('k', () => false), ctx.activity(work, 'a')]), /Use ctx\.all, ctx\.allSettled, ctx\.race or ctx\.any for a condition/],
    ['waits in two scopes', (ctx) => Promise.all([ctx.cancellationScope((scope) => scope.sleep(1)), ctx.cancellationScope((scope) => scope.sleep(2))]), /one cancellation scope at a time/],
    ['service operations', (ctx) => Promise.all([1, 2].map(() => ctx.serviceOperation(charge))), /Await service operation billing\/invoices\/charge on its own/],
  ];
  for (const [name, body, instead] of alone) {
    test(`${name} can't, and the refusal says what to write instead`, async () => {
      const { results } = await drive(workflow(body), []);
      const [result] = results;
      assert.equal(result?.outcome, 'refused', JSON.stringify(result));
      const { kind, message } = (result as Extract<ActivationResult, { outcome: 'refused' }>).refusal;
      assert.equal(kind, 'ungrouped_concurrent_await');
      assert.match(message, instead);
    });
  }
});

describe("The run's cancellation while a workflow awaits several steps", () => {
  const cleansUp: Body = async (ctx) => {
    const branch = async (name: string, seconds: number): Promise<unknown> => {
      try {
        return await (seconds > 0 ? ctx.sleep(seconds) : ctx.activity(work, name));
      } catch (error) {
        assert.ok(error instanceof CancelledError);
        return await ctx.activity(work, `undo ${name}`);
      }
    };
    return await Promise.all([branch('a', 0), branch('b', 60), branch('c', 0)]);
  };

  test('every branch sees it, and the delivery names every step', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(workflow(cleansUp), [(h) => h.requestRunCancellation('stop'), (h) => h.complete(4, 'x').complete(5, 'y').complete(6, 'z')], undefined, mode);
      assert.deepEqual(results.map(sent), [
        ['schedule_activity 1', 'start_timer 2', 'schedule_activity 3'],
        ['deliver-cancellation 1', 'schedule_activity 4', 'schedule_activity 5', 'schedule_activity 6'],
        ['complete_workflow'],
      ]);
      assert.deepEqual((results[1]?.steps[0] as { awaited?: unknown }).awaited, [1, 2, 3]);
      assert.deepEqual(ends(await replay(workflow(cleansUp), history.events)), ['x', 'y', 'z']);
    }
  });

  test('a child whose cancellation the delivery requests stands between the ended steps and the delivery', async () => {
    const body: Body = async (ctx) => {
      try {
        return await Promise.all([ctx.activity(work, 'a'), ctx.sleep(60), ctx.waitForSignal(go), ctx.child(kid, { cancellationPolicy: 'try_cancel' })]);
      } catch (error) {
        assert.ok(error instanceof CancelledError);
        return await ctx.activity(work, 'undo');
      }
    };
    const { history } = await drive(workflow(body), [(h) => h.requestRunCancellation('stop'), (h) => h.complete(5, 'undone')]);
    const events = history.events.flatMap((event) =>
      event.event_type === 'CooperativeCancellationDelivered' ? [{ ...event, event_type: 'ChildCancellationRequested', payload: { sequence: 4, policy: 'try_cancel' } }, event] : [event],
    );
    assert.deepEqual(ends(await replay(workflow(body), events.map((event, index) => ({ ...event, sequence: index + 1 })))), 'undone');
  });

  describe('while the Server waits for an activity to stop', () => {
    const slow = defineActivity<[], string>('test.slow', { cancellationPolicy: 'wait_cancellation_completed' });
    const orders: Record<string, (ctx: WorkflowContext) => Array<PromiseLike<unknown>>> = {
      'the activity first': (ctx) => [ctx.activity(slow), ctx.sleep(60), ctx.waitForSignal(go)],
      'the activity last': (ctx) => [ctx.sleep(60), ctx.waitForSignal(go), ctx.activity(slow)],
    };
    const combinators: Record<string, (steps: Array<PromiseLike<unknown>>) => Promise<unknown>> = {
      all: (steps) => Promise.all(steps),
      race: (steps) => Promise.race(steps),
      allSettled: async (steps) => {
        const [first] = await Promise.allSettled(steps);
        throw first?.status === 'rejected' ? first.reason : new Error('not cancelled');
      },
    };
    for (const [order, steps] of Object.entries(orders)) {
      for (const [name, combine] of Object.entries(combinators)) {
        for (const stops of ['is cancelled', 'finishes']) {
          test(`${name}, ${order}, which ${stops}: the workflow sees the delivery, and its cleanup runs`, async () => {
            const definition = workflow(async (ctx) => {
              try {
                await combine(steps(ctx));
                return 'not cancelled';
              } catch (error) {
                assert.ok(error instanceof CancelledError, String(error));
                return await ctx.activity(work, 'undo');
              }
            });
            for (const mode of ['warm', 'cold'] as const) {
              let held = true;
              const base = stubRoutes();
              const routes: WorkflowTaskRoutes = { ...base, deliverRunCancellation: (request) => (held ? { delivered: false } : (base.deliverRunCancellation as NonNullable<WorkflowTaskRoutes['deliverRunCancellation']>)(request)) };
              const sequence = order === 'the activity first' ? 1 : 3;
              const timer = order === 'the activity first' ? 2 : 1;
              const { results, history } = await drive(
                definition,
                [
                  (h) => h.requestRunCancellation('stop'),
                  (h) => {
                    held = false;
                    h.add('ActivityCancelled', { sequence, activity_type: 'test.slow', workflow_command_id: h.runCancellation });
                    h.add('TimerCancelled', { sequence: timer, delay_seconds: 60, workflow_command_id: h.runCancellation });
                    if (stops === 'finishes') {
                      h.complete(sequence, 'finished after all');
                    }
                    h.add('ActivityCancellationAcknowledged', { sequence });
                  },
                  (h) => h.complete(4, 'undone'),
                ],
                options({ routes }),
                mode,
              );
              assert.deepEqual(sent(results[1] as ActivationResult), []);
              assert.deepEqual(sent(results[2] as ActivationResult), ['deliver-cancellation 1', 'schedule_activity 4'], `${mode} ${JSON.stringify(results[2])}`);
              assert.deepEqual(ends(results[3]), 'undone');
              assert.deepEqual(ends(await replay(definition, history.events)), 'undone');
            }
          });
        }
      }
    }
  });

  // A child that has to stop first holds the delivery, and ends while the other branches have further steps.
  for (const [child, end] of Object.entries({
    fails: (h: History) => h.childFailed(2, 'no', 'Oops'),
    completes: (h: History) => h.childCompleted(2, 'done'),
    'is cancelled': (h: History) => h.add('ChildRunCancelled', { sequence: 2 }),
  })) {
    for (const [step, type] of [
      ['an activity', 'ActivityCancelled'],
      ['a timer', 'TimerCancelled'],
    ] as const) {
      test(`the cleanup runs once when the child ${child} that held the delivery, beside ${step}`, async () => {
        const definition = workflow(async (ctx) => {
          const steps = async (...parts: Array<() => PromiseLike<unknown>>): Promise<void> => {
            for (const part of parts) {
              await part();
            }
          };
          const kid = async (): Promise<void> => {
            await Promise.resolve(ctx.child('test.child', { cancellationPolicy: 'wait_cancellation_completed' })).catch((error: unknown) => {
              assert.ok(!(error instanceof CancelledError) || error.scopeId !== 'root', String(error));
            });
            await ctx.activity(work, 'behind the child');
          };
          try {
            await Promise.all([
              steps(() => ctx.activity(work, 'a'), () => ctx.activity(work, 'behind a')),
              kid(),
              steps(() => (type === 'TimerCancelled' ? ctx.sleep(600) : ctx.activity(work, 'b'))),
            ]);
          } catch (error) {
            assert.ok(error instanceof CancelledError && error.scopeId === 'root', String(error));
            return await ctx.activity(work, 'undo');
          }
          return 'not cancelled';
        });
        const history = new History();
        let held = true;
        const routes: WorkflowTaskRoutes = {
          ...stubRoutes(),
          deliverRunCancellation: ({ awaited, sequence, call_kind }) => {
            const request = history.runCancellation;
            if (held) {
              assert.deepEqual(awaited, [2, 3]);
              history.add('ChildCancellationRequested', { sequence: 2, parent_request_id: request });
              history.add(type, { sequence: 3, ...(type === 'ActivityCancelled' ? { activity_type: 'test.work', workflow_command_id: request } : {}) });
              return { delivered: false };
            }
            history.add('CooperativeCancellationDelivered', { workflow_command_id: request, sequence, call_kind, sequence_span: 1, operation_sequence_span: 1, ...(awaited === undefined ? {} : { awaited }) });
            return { delivered: true };
          },
          recordedSince: async (length: number) => structuredClone(history.events.slice(length)),
        };
        const activate = async (): Promise<ActivationResult> => {
          const run = new WorkflowRun(definition, options({ routes }));
          try {
            const result = await run.activate(structuredClone(history.events), history.handOut());
            // The routes have recorded theirs.
            history.record(result.steps.filter(({ kind }) => kind !== 'route'));
            return result;
          } finally {
            run.dispose();
          }
        };
        await activate();
        history.complete(1, 'a').requestRunCancellation('stop');
        assert.equal((await activate()).outcome, 'released');
        held = false;
        end(history);
        const result = await activate();
        const last = result.steps.at(-1);
        assert.deepEqual([result.outcome, last?.kind === 'command' && last.command['arguments']], ['open', ['undo']], JSON.stringify(result));
        history.complete(4, 'undone');
        assert.equal(ends(await activate()), 'undone');
      });
    }
  }

  test('a held delivery that succeeds is asked for once, also if the task reads history again', { timeout: 10_000 }, async () => {
    const slow = defineActivity<[], string>('test.slow', { cancellationPolicy: 'wait_cancellation_completed' });
    const definition = workflow(async (ctx) => {
      const branch = async (step: PromiseLike<unknown>): Promise<unknown> => {
        try {
          return await step;
        } catch (error) {
          assert.ok(error instanceof CancelledError, String(error));
          return await ctx.activity(work, 'undo');
        }
      };
      return await Promise.all([branch(ctx.activity(slow)), branch(ctx.activity(slow))]);
    });
    let held = true;
    let asked = 0;
    const history = new History();
    const base = stubRoutes();
    const routes: WorkflowTaskRoutes = {
      ...base,
      deliverRunCancellation: ({ awaited, sequence, call_kind }) => {
        if (held) {
          return { delivered: false };
        }
        if (++asked === 1) {
          history.add('CooperativeCancellationDelivered', { workflow_command_id: history.runCancellation, sequence, call_kind, sequence_span: 1, operation_sequence_span: 1, awaited });
        }
        return asked < 5 ? { delivered: true } : { delivered: false };
      },
      recordedSince: async (length: number) => structuredClone(history.events.slice(length)),
    };
    const stop = (h: History): void => {
      held = false;
      for (const sequence of [1, 2]) {
        h.add('ActivityCancelled', { sequence, activity_type: 'test.slow', workflow_command_id: h.runCancellation });
      }
      h.complete(1, 'finished after all');
      h.add('ActivityCancellationAcknowledged', { sequence: 1 }).add('ActivityCancellationAcknowledged', { sequence: 2 });
    };
    const { results } = await drive(definition, [(h) => h.requestRunCancellation('stop'), stop], options({ routes }), 'warm', undefined, history);
    assert.equal(asked, 1);
    assert.deepEqual(sent(results[2] as ActivationResult).slice(-2), ['schedule_activity 3', 'schedule_activity 4'], JSON.stringify(results[2]));
  });

  test('steps that were never sent are not started to be cancelled', async () => {
    const body: Body = async (ctx) => {
      await ctx.activity(work, 'first');
      return await cleansUp(ctx);
    };
    const { results, history } = await drive(workflow(body), [(h) => h.complete(1, 'first').requestRunCancellation('stop'), (h) => h.complete(3, 'x').complete(4, 'y').complete(5, 'z')]);
    assert.deepEqual(sent(results[1] as ActivationResult), ['deliver-cancellation 2', 'schedule_activity 3', 'schedule_activity 4', 'schedule_activity 5']);
    assert.deepEqual(ends(await replay(workflow(body), history.events)), ['x', 'y', 'z']);
  });
});

describe('Branches that cancel scopes of their own', () => {
  test('each scope opens in a task of its own, and the other branch goes on in the same order on replay', async () => {
    const branch = (ctx: WorkflowContext, name: string): Promise<string> =>
      ctx.cancellationScope(async (scope) => {
        scope.cancel('enough');
        return await ctx.cancellationShield(() => ctx.activity(work, name));
      });
    const steps: Body = async (ctx) => {
      await ctx.sideEffect(() => 1);
      await ctx.sideEffect(() => 2);
      return await ctx.activity(work, 'c');
    };
    const body: Body = (ctx) => Promise.all([branch(ctx, 'a'), branch(ctx, 'b'), steps(ctx)]);
    const finish = [(h: History) => h, (h: History) => h.complete(9, 'c').complete(6, 'b').complete(3, 'a')];
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(workflow(body), finish, undefined, mode);
      assert.deepEqual(results.slice(0, 2).map(sent), [
        ['cancellation-scopes/open 1', 'request_scope_cancellation 2', 'schedule_activity 3'],
        ['cancellation-scopes/open 4', 'request_scope_cancellation 5', 'schedule_activity 6', 'record_side_effect 7', 'record_side_effect 8', 'schedule_activity 9'],
      ]);
      assert.deepEqual(ends(results.at(-1)), ['a', 'b', 'c'], mode);
      assert.deepEqual(ends(await replay(workflow(body), history.events)), ['a', 'b', 'c'], mode);
    }
  });
});

/** A step of a random program, or branches that are awaited together. */
type Part = { is: 'activity' | 'timer' | 'child' | 'signal' | 'race' | 'losing group' | 'true condition' | 'side effect' | 'signals in a scope' } | { is: 'branches'; branches: Part[][] } | { is: 'scope'; cleanup: Part[]; rest: Part[] };

/** `scopes` is how often a step is a scope that the workflow cancels itself, cleans up after in a shield, and goes on in. */
function randomParts(random: () => number, depth: number, scopes = 0, handler = false): Part[] {
  const all = ['activity', 'timer', 'child', 'signal', 'race', 'losing group', 'true condition', 'side effect', 'signals in a scope'] as const;
  const kinds = handler ? all : all.slice(0, -1);
  const some = (): Part[] => randomParts(random, depth - 1, scopes, handler);
  return Array.from({ length: 1 + Math.floor(random() * 3) }, () => {
    if (scopes > 0 && depth > 0 && random() < scopes) {
      return { is: 'scope', cleanup: some(), rest: some() };
    }
    return depth > 0 && random() < 0.3 ? { is: 'branches', branches: Array.from({ length: 2 + Math.floor(random() * 2) }, some) } : { is: kinds[Math.floor(random() * kinds.length)] as (typeof kinds)[number] };
  });
}

/** Runs the parts one after the other. `seen` gets each one that ends. */
async function runParts(root: WorkflowContext, parts: Part[], seen: string[], ctx: WorkflowContext | ScopeContext = root): Promise<void> {
  for (const part of parts) {
    switch (part.is) {
      case 'activity': await ctx.activity(work, 'a'); break;
      case 'timer': await ctx.sleep(1); break;
      case 'child': await ctx.child(kid); break;
      case 'signal': await ctx.waitForSignal(go); break;
      case 'side effect': await ctx.sideEffect(() => 'noted'); break;
      case 'signals in a scope': {
        const { key } = await root.cancellationScope((scope) => scope.race({ one: scope.waitForSignal(go), other: scope.waitForSignal(go) }));
        seen.push(key);
        break;
      }
      case 'race': await ctx.race({ work: ctx.activity(work, 'raced'), timer: ctx.sleep(2) }); break;
      case 'true condition': await ctx.race({ ready: ctx.condition('ready', () => true), timer: ctx.sleep(4) }); break;
      case 'losing group': {
        const group = ctx.all([ctx.child(kid), ctx.child(kid)]);
        await ctx.race({ timer: ctx.sleep(3), group });
        await group;
        break;
      }
      case 'scope':
        try {
          await root.cancellationScope(async (scope) => {
            scope.cancel('given up');
            await root.cancellationShield(() => runParts(root, part.cleanup, seen));
            await runParts(root, part.rest, seen, scope);
          });
        } catch (error) {
          if (!(error instanceof CancelledError)) {
            throw error;
          }
        }
        break;
      case 'branches':
        await Promise.all(part.branches.map(async (branch) => {
          try {
            await runParts(root, branch, seen, ctx);
          } catch (error) {
            if (!(error instanceof CancelledError)) {
              throw error;
            }
            await ctx.sideEffect(() => 'undoing');
            await ctx.activity(work, 'undo');
          }
        }));
    }
    seen.push(part.is);
  }
}

/** What a workflow can't do in a scope, or in several at once. The random programs with scopes run into it now and then. */
const REFUSED = new Set(['ungrouped_concurrent_await', 'unsupported_group_member', 'unsupported_operation']);
const isRefused = (result: ActivationResult): boolean => {
  const refusal = result.outcome === 'refused' ? result.refusal : result.outcome === 'nondeterminism' ? result.nondeterminism.cause : undefined;
  return refusal !== undefined && REFUSED.has(refusal.kind);
};

/** Runs a random program to its end against a Server that goes on while a task runs. Each task must replay to the same steps. */
async function check(seed: number, { scopes = 0, handler = false } = {}): Promise<'completed' | 'cancelled' | 'refused'> {
  const random = prng(seed);
  const deep = scopes > 0 ? 2 : 1;
  const parts: Part[] = [...randomParts(random, 0, 0, handler), { is: 'branches', branches: [randomParts(random, deep, scopes, handler), randomParts(random, deep, scopes, handler)] }, ...randomParts(random, 1, scopes, handler)];
  const definition = workflow(async (ctx) => {
    const seen: string[] = [];
    for (const signal of handler ? [note, go] : [note]) {
      ctx.setSignalHandler(signal, (count) => {
        seen.push(`${signal.name} ${count}`);
      });
    }
    await runParts(ctx, parts, seen);
    return seen;
  });
  const notes = prng(seed + 1);
  let noted = 0;
  const history = new History({ whole: true });
  const cancelAt = Math.floor(random() * 12);
  const open = (): HistoryEvent[] =>
    history.events.filter(
      ({ event_type: type, payload }) =>
        ['ActivityScheduled', 'TimerScheduled', 'ChildWorkflowScheduled'].includes(type) &&
        !history.events.some((event) => event.payload['sequence'] === payload['sequence'] && /^(Activity|Timer|ChildRun)(Completed|Fired|Cancelled)$/.test(event.event_type)),
    );
  const finish = ({ event_type: type, payload }: HistoryEvent): void => {
    const sequence = payload['sequence'] as number;
    if (type === 'ActivityScheduled') {
      history.complete(sequence, 'done');
    } else if (type === 'TimerScheduled') {
      history.fire(sequence);
    } else {
      history.childCompleted(sequence, 'kid');
    }
    const path = payload['parallel_group_path'] as Array<Record<string, unknown>> | undefined;
    const race = path?.[0] ?? payload;
    if (race['parallel_group_mode'] === 'select' && !history.resolved(String(race['parallel_group_id']))) {
      const same = (event: HistoryEvent): boolean => {
        const other = (event.payload['parallel_group_path'] as Array<Record<string, unknown>> | undefined)?.[0] ?? event.payload;
        return other['parallel_group_id'] === race['parallel_group_id'] && other['selection_member_key'] === race['selection_member_key'];
      };
      if (!open().some(same)) {
        history.resolve(sequence);
      }
    }
  };
  let signals = 0;
  let opened = 0;
  const happen = (chance: number): void => {
    while (random() < chance) {
      const steps = open();
      if (steps.length > 0 && random() < 0.8) {
        finish(steps[Math.floor(random() * steps.length)] as HistoryEvent);
      } else if (signals < 6) {
        history.signal('go', [++signals]);
      }
    }
  };
  const context = (): string => `seed ${seed}: ${JSON.stringify(parts)}`;
  let run = null as WorkflowRun | null;
  try {
    for (let task = 0; task < 150; task++) {
      // The Server has a route's step when the call returns, and the others when the task ends.
      const boundary = (request: Parameters<WorkflowTaskRoutes['deliverScope']>[0] | Parameters<NonNullable<WorkflowTaskRoutes['deliverRunCancellation']>>[0]) => ({
        sequence: request.sequence,
        call_kind: request.call_kind,
        sequence_span: request.sequence_span,
        ...(request.operation_sequence === null ? {} : { operation_sequence: request.operation_sequence, operation_sequence_span: request.operation_sequence_span }),
      });
      const routes: WorkflowTaskRoutes = {
        ...stubRoutes(),
        openScope: (request) => {
          const scope = `scope-${++opened}`;
          history.recordRoute({ kind: 'route', route: 'cancellation-scopes/open', scope_id: scope, ...request });
          return { scope_id: scope };
        },
        checkpoint: ({ checkpoint_id, start_sequence, commands }) => {
          let next = start_sequence;
          history.recordRoute({ kind: 'route', route: 'cancellation-scopes/checkpoint', checkpoint_id, start_sequence, commands: commands.map((command) => ({ sequence: command.type === 'resolve_condition_wait' ? null : next++, command })) });
        },
        deliverScope: (request) => {
          happen(0.4);
          history.recordRoute({ kind: 'route', route: 'cancellation-scopes/deliver', scope_id: request.scope_id, ...boundary(request) });
          return { delivered: true };
        },
        deliverRunCancellation: (request) => {
          happen(0.5);
          history.recordRoute({ kind: 'route', route: 'deliver-cancellation', ...boundary(request), ...(request.awaited === undefined ? {} : { awaited: request.awaited }) });
          return { delivered: true };
        },
        recordedSince: (known) => history.events.slice(known),
      };
      const start = history.handOut();
      const activate = async (): Promise<ActivationResult> => {
        run ??= new WorkflowRun(definition, options());
        return await run.activate(history.events.slice(), start, routes);
      };
      let result: ActivationResult;
      try {
        result = await activate();
      } catch (error) {
        assert.ok(error instanceof OutdatedRunError, `${context()} ${String(error)}`);
        run?.dispose();
        run = null;
        result = await activate();
      }
      if (scopes > 0 && isRefused(result)) {
        return 'refused';
      }
      assert.ok(['open', 'completed', 'failed'].includes(result.outcome), `${context()} task ${task}: ${JSON.stringify(result)}`);
      if (random() < 0.4) {
        happen(0.5);
      }
      history.record(result.steps.filter((step) => step.kind !== 'route'));
      const again = await replay(definition, history.events);
      if (scopes > 0 && isRefused(again)) {
        return 'refused';
      }
      assert.ok(['open', 'completed', 'failed'].includes(again.outcome), `${context()} replay after task ${task}: ${JSON.stringify(again)}`);
      if (result.outcome !== 'open') {
        assert.equal(again.outcome, result.outcome, context());
        assert.ok(sent(again).every((step) => /^(complete|fail)_workflow$/.test(step)), `${context()} ${sent(again).join()}`);
        return result.outcome === 'completed' ? 'completed' : 'cancelled';
      }
      if (random() < 0.4) {
        run?.dispose();
        run = null;
      }
      if (notes() < 0.3) {
        history.signal('note', [++noted]);
      }
      if (task === cancelAt) {
        history.requestRunCancellation('stop');
      }
      const before = history.events.length;
      happen(0.6);
      if (history.events.length === before) {
        const [next] = open();
        if (next === undefined) {
          history.signal('go', [++signals]);
        } else {
          finish(next);
        }
      }
    }
  } finally {
    run?.dispose();
  }
  assert.fail(`${context()} doesn't end`);
}

const PROGRAMS = Number(process.env['DW_PLAIN_STEPS_PROGRAMS'] ?? 400);
const FIRST = Number(process.env['DW_PLAIN_STEPS_SEED'] ?? 1);
test(`${PROGRAMS} random programs replay to the same steps, with a cancellation at any time`, async (t) => {
  const seen = { completed: 0, cancelled: 0, refused: 0 };
  for (let seed = FIRST; seed < FIRST + PROGRAMS; seed++) {
    seen[await check(seed)]++;
  }
  t.diagnostic(JSON.stringify(seen));
  assert.ok(PROGRAMS < 100 || (seen.completed > PROGRAMS / 20 && seen.cancelled > PROGRAMS / 20), JSON.stringify(seen));
});

/** Programs in which two branches with scopes once replayed to other steps than the tasks had sent. */
const FOUND = [45, 378, 2465, 3613, 5469, 5489, 6348, 7000, 7735, 9146, 10271, 12925, 13269, 14285, 16391, 16444, 36465, 37911];
const FOUND_WITH_HANDLER = [2530, 13690, 16363];
test('programs whose branches cancel scopes of their own replay to the same steps', async () => {
  for (const seed of FOUND) {
    await check(seed, { scopes: 0.3 });
  }
  for (const seed of FOUND_WITH_HANDLER) {
    await check(seed, { scopes: 0.3, handler: true });
  }
});

test(`${PROGRAMS} random programs that also cancel scopes of their own replay to the same steps`, async (t) => {
  const seen = { completed: 0, cancelled: 0, refused: 0 };
  for (let seed = FIRST; seed < FIRST + PROGRAMS; seed++) {
    seen[await check(seed, { scopes: 0.3, handler: seed % 2 === 0 })]++;
  }
  t.diagnostic(JSON.stringify(seen));
  assert.ok(PROGRAMS < 100 || (seen.completed > PROGRAMS / 20 && seen.cancelled > PROGRAMS / 20), JSON.stringify(seen));
});
