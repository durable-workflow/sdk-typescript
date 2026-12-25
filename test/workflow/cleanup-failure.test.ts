// How a cancelled workflow says whether its cleanup went well: the marker on
// `fail_workflow`, and what a replay makes of the outcome that history records.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { WorkflowClosedError } from '../../src/client/index.ts';
import { type ActivationResult, CancelledError, ChildWorkflowFailure, defineActivity, defineWorkflow, type HistoryEvent, implementActivity, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { drive, History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

const commands = (result: ActivationResult) => result.steps.flatMap((step) => (step.kind === 'command' ? [step.command] : []));

const later = (ctx: WorkflowContext) => ctx.sleep(3600);

/** Workflows that a cancellation ends, and no other error. */
const clean: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
  'a step': async (ctx) => later(ctx),
  'a group': async (ctx) => ctx.all([ctx.sleep(7200), later(ctx)]),
  'a race': async (ctx) => ctx.race({ paid: ctx.condition('paid', () => false), late: later(ctx) }),
  'a saga': async (ctx) =>
    ctx.saga().run(async (saga) => {
      saga.addCompensation('undo', () => ctx.sideEffect(() => 'undone'));
      await later(ctx);
    }),
  'a catch that cleans up and throws it again': async (ctx) => {
    try {
      await later(ctx);
    } catch (error) {
      await ctx.sideEffect(() => 'cleaned');
      throw error;
    }
  },
};

/** A run that is cancelled inside a scope may end with the scope's error. */
const scoped: typeof clean = {
  'a scope': async (ctx) => ctx.cancellationScope(async (scope) => scope.sleep(3600)),
  'a scope in a scope': async (ctx) => ctx.cancellationScope(async (outer) => outer.cancellationScope(async (inner) => inner.sleep(3600))),
};

/** The same with an error of the cleanup. */
const scopedFailing: typeof clean = {
  'another error after a scope': async (ctx) => ctx.cancellationScope(async (scope) => scope.sleep(3600)).then(null, () => Promise.reject(new Error('refund failed'))),
};

/** Cancels a scope of its own and waits in it, as a cleanup that takes too long. */
const givesUp = (ctx: WorkflowContext) =>
  ctx.cancellationScope(async (scope) => {
    scope.cancel('the refund takes too long');
    await scope.sleep(3600);
  });
const waits: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
  'outside a scope': later,
  'in a scope': scoped['a scope'] as (typeof clean)[string],
  'in a scope in a scope': scoped['a scope in a scope'] as (typeof clean)[string],
};
/** How a cleanup goes that began with `error`, and whether the workflow still ends with the interruption. */
const cleanups: Record<string, [run: (ctx: WorkflowContext, error: unknown) => Promise<unknown>, ends: boolean]> = {
  finishes: [async (ctx) => ctx.cancellationShield(async () => ctx.sideEffect(() => 'refunded')), true],
  'gives up, and the workflow ends with the interruption all the same': [async (ctx) => ctx.cancellationShield(() => givesUp(ctx).catch(() => undefined)), true],
  throws: [async () => Promise.reject(new Error('refund failed')), false],
  'gives up': [async (ctx) => givesUp(ctx), false],
  'gives up in a shield': [async (ctx) => ctx.cancellationShield(() => givesUp(ctx)), false],
  'throws a CancelledError that it made itself': [async (_ctx, error) => Promise.reject(new CancelledError((error as Error).message, (error as CancelledError).scopeId)), false],
};

/** Workflows whose cleanup has an error of its own. */
const failing: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
  'another error': async (ctx) => later(ctx).then(null, () => Promise.reject(new Error('refund failed'))),
  'another error with the cancellation as its cause': async (ctx) => later(ctx).then(null, (cause: unknown) => Promise.reject(new Error('refund failed', { cause }))),
  'an AggregateError': async (ctx) => later(ctx).then(null, (error: unknown) => Promise.reject(new AggregateError([error, new Error('no stock')], 'refund failed'))),
  'a cancellation with another error as its cause': async (ctx) =>
    later(ctx).then(null, () => Promise.reject(Object.assign(new CancelledError('cancelled'), { cause: new Error('refund failed') }))),
  'a saga whose compensation failed': async (ctx) =>
    ctx.saga().run(async (saga) => {
      saga.addCompensation('refund', () => Promise.reject(new Error('refund failed')));
      await later(ctx);
    }),
};

async function cancelled(run: (ctx: WorkflowContext) => Promise<unknown>, mode: 'warm' | 'cold') {
  const flow = defineWorkflow('cf.flow', run) as Definition;
  const { results, history } = await drive(flow, [(h) => h.requestRunCancellation('sold out')], options(), mode);
  return { flow, closing: results.flatMap(commands).at(-1), history };
}

describe('A cancelled workflow', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, run] of Object.entries(clean)) {
      test(`${name}: says that the cancellation ended it (${mode})`, async () => {
        const { closing } = await cancelled(run, mode);
        assert.deepEqual([closing?.type, closing?.['failure']], ['fail_workflow', { interruption: 'cancellation' }]);
      });
    }
    for (const [name, run] of Object.entries(failing)) {
      test(`${name}: is a failed cleanup (${mode})`, async () => {
        const { closing } = await cancelled(run, mode);
        assert.deepEqual([closing?.type, closing?.['failure']], ['fail_workflow', undefined]);
        assert.match(String(closing?.['message']), /refund failed|cancelled/);
      });
    }
  }

  for (const [where, wait] of Object.entries(waits)) {
    for (const [name, [cleanUp, ends]] of Object.entries(cleanups)) {
      for (const how of ['cancelled', 'at its time limit'] as const) {
        for (const mode of ['warm', 'cold'] as const) {
          test(`${how} ${where}, and its cleanup ${name} (${mode})`, async () => {
            const flow = defineWorkflow('cf.interrupted', async (ctx) => {
              try {
                await wait(ctx);
              } catch (error) {
                await cleanUp(ctx, error);
                throw error;
              }
            }) as Definition;
            const interrupt = (history: History) => (how === 'cancelled' ? history.requestRunCancellation('sold out') : history.requestTimeoutCleanup());
            const run = (tasks: number) => drive(flow, [interrupt, ...Array(tasks).fill(() => undefined)], options(), mode, undefined, new History({ whole: true }));
            // A cleanup that cancels a scope of its own needs one more task.
            let { results, history } = await run(0);
            if (results.at(-1)?.outcome === 'open') {
              ({ results, history } = await run(1));
            }
            const closing = commands(results.at(-1) as ActivationResult).filter(({ type }) => type === 'fail_workflow');
            assert.equal(closing.length, 1, JSON.stringify(results));
            const interruption = how === 'cancelled' ? 'cancellation' : 'timeout_cleanup';
            // While the run's request isn't delivered at the root, it also takes the scope that a cleanup without a
            // shield opens. So the interruption ends that cleanup, as on a Server, and not the scope's own request.
            const interrupted = ends || (name === 'gives up' && where !== 'outside a scope');
            assert.deepEqual(closing[0]?.['failure'], interrupted ? { interruption } : undefined);
            assert.equal((await replay(flow, history.events)).outcome, 'failed');
          });
        }
      }
    }
  }

  test('a child that is cancelled through its parent: the lineage of its scope begins with the parent\'s request', async () => {
    for (const [entries, marker] of [
      [['parent-request-1', 'run-request-1'], { interruption: 'cancellation' }],
      [['parent-request-1'], undefined],
    ] as const) {
      const cancel = (history: History): void => {
        history.requestRunCancellation('sold out');
        history.propagateScopeRequest('scope-1', 'root');
        const { cancellation } = history.events.at(-1)?.payload as { cancellation: { lineage: Record<string, unknown>[] } };
        cancellation.lineage = [...entries.map((request) => ({ scope_id: 'root', request_id: request })), ...cancellation.lineage.slice(1)];
      };
      const { results } = await drive(defineWorkflow('cf.child', scoped['a scope'] as (typeof clean)[string]) as Definition, [cancel]);
      assert.deepEqual(results.flatMap(commands).at(-1)?.['failure'], marker);
    }
  });

  test('says nothing about a cancellation that was not the run\'s own', async () => {
    const flow = defineWorkflow('cf.own-scope', async (ctx) => {
      await ctx.cancellationScope(async (scope) => {
        await scope.cancel('enough');
        await scope.sleep(3600);
      });
    }) as Definition;
    const { results } = await drive(flow, []);
    assert.equal(results.flatMap(commands).at(-1)?.['failure'], undefined);
  });
});

describe('The recorded outcome of a cleanup', () => {
  const [error, returns] = [failing['another error'], async (ctx: WorkflowContext) => later(ctx).catch(() => 'cleaned')] as const;

  /** The history of a run that `run` made, closed with `outcome`. */
  async function closedWith(run: (ctx: WorkflowContext) => Promise<unknown>, outcome: string): Promise<{ flow: Definition; events: HistoryEvent[] }> {
    const { flow, history } = await cancelled(run, 'cold');
    const events = structuredClone(history.events) as HistoryEvent[];
    const close = events.at(-1) as HistoryEvent;
    Object.assign(close, { event_type: 'WorkflowCancelled', payload: { closed_reason: 'cancelled', cancellation_cleanup: { outcome } } });
    return { flow, events };
  }

  for (const outcome of ['failed', 'completed']) {
    test(`${outcome}: a workflow that threw replays`, async () => {
      const { flow, events } = await closedWith(error as (ctx: WorkflowContext) => Promise<unknown>, outcome);
      const answer = await replay(flow, events);
      assert.deepEqual([answer.outcome, answer.steps], ['failed', []]);
    });
  }

  test('failed: a workflow that returns is not the one that history records', async () => {
    const { flow, events } = await closedWith(returns, 'failed');
    assert.equal((await replay(flow, events)).outcome, 'nondeterminism');
  });

  for (const outcome of ['deadline_expired', 'invented']) {
    test(`${outcome}: the end of the workflow is not compared`, async () => {
      for (const run of [error as (ctx: WorkflowContext) => Promise<unknown>, returns]) {
        const { flow, events } = await closedWith(run, outcome);
        assert.notEqual((await replay(flow, events)).outcome, 'nondeterminism');
      }
    });
  }
});

describe('The test environment', () => {
  const refund = defineActivity<[], void>('cf.refund', { retryPolicy: { maxAttempts: 1 } });
  const order = defineWorkflow('cf.order', async (ctx) => {
    try {
      await later(ctx);
    } catch (error) {
      await ctx.activity(refund);
      throw error;
    }
  });
  const works = implementActivity(refund, async () => {
    throw new Error('card declined');
  });

  for (const [name, run] of Object.entries({ ...clean, ...scoped, ...failing, ...scopedFailing })) {
    const reason = name in failing || name in scopedFailing ? 'cleanup_failed' : 'cancelled';
    test(`${name}: closes as ${reason}`, async () => {
      const flow = defineWorkflow('cf.env', run);
      const env = new WorkflowTestEnvironment({ workflows: [flow] });
      const handle = await env.start(flow);
      await env.sleep(5);
      await handle.cancel();
      const error = await handle.result().catch((thrown: unknown) => thrown);
      assert.ok(error instanceof WorkflowClosedError);
      assert.deepEqual([error.status, error.closedReason, error.cleanupFailure === null], ['cancelled', reason, reason === 'cancelled']);
    });
  }

  test('reports a failed cleanup with its error', async () => {
    const env = new WorkflowTestEnvironment({ workflows: [order], activities: [works] });
    const handle = await env.start(order);
    await handle.cancel('sold out');
    await assert.rejects(handle.result(), (error: unknown) => {
      assert.ok(error instanceof WorkflowClosedError);
      assert.deepEqual([error.status, error.closedReason, error.cleanupFailure], ['cancelled', 'cleanup_failed', { type: 'ActivityFailure', message: 'card declined' }]);
      return true;
    });
  });
});

test('A parent learns why its cancelled child closed', async () => {
  for (const [recorded, seen] of [['cancelled', 'cancelled'], ['cleanup_failed', 'cleanup_failed'], ['cleanup_timed_out', 'cleanup_timed_out'], ['invented', 'invented'], [undefined, 'cancelled']]) {
    const parent = defineWorkflow('cf.parent', async (ctx) => ctx.child('cf.child').catch((error: unknown) => [(error as ChildWorkflowFailure).closedReason, (error as ChildWorkflowFailure).message])) as Definition;
    const { results } = await drive(parent, [(h) => h.add('ChildRunCancelled', { sequence: 1, closed_reason: recorded, message: 'Workflow cancelled: sold out' })]);
    assert.deepEqual(results.flatMap(commands).at(-1)?.['result'], [seen, 'Workflow cancelled: sold out']);
  }
});
