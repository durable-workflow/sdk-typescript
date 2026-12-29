import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  ApplicationFailure,
  CancelledError,
  defineSignal,
  defineWorkflow,
  type ScopeContext,
  type WorkflowContext,
} from '../../src/index.ts';
import { replay, WorkflowTestEnvironment } from '../../src/testing/index.ts';

const stop = defineSignal<[]>('stop');

const quick = defineWorkflow('scoped.group.quick', async (_ctx, label: string) => `quick:${label}`);
const failing = defineWorkflow('scoped.group.failing', async (_ctx, label: string) => {
  throw ApplicationFailure.nonRetryable(`boom:${label}`, 'Boom');
});

describe('child workflows in groups and races inside a cancellation scope', () => {
  test('scope.all runs children with cancellation_scope_id and replays', async () => {
    const env = new WorkflowTestEnvironment({ workflows: [quick] });
    const parent = defineWorkflow('scoped.group.all', async (ctx: WorkflowContext) =>
      ctx.cancellationScope((scope) => scope.all([scope.child(quick, { args: ['a'] }), scope.child(quick, { args: ['b'] })])),
    );
    const handle = await env.start(parent);
    assert.deepEqual(await handle.result(), ['quick:a', 'quick:b']);
    const events = handle.history();
    const scopeId = events.find((e) => e.event_type === 'CancellationScopeOpened')?.payload['scope_id'];
    const scheduled = events.filter((e) => e.event_type === 'ChildWorkflowScheduled');
    assert.equal(scheduled.length, 2);
    for (const event of scheduled) {
      assert.equal(event.payload['cancellation_scope_id'], scopeId);
      assert.ok(typeof event.payload['parallel_group_id'] === 'string');
    }
    const replayed = await replay(parent, events);
    assert.equal(replayed.outcome, 'completed');
    assert.deepEqual(replayed.result, ['quick:a', 'quick:b']);
  });

  test('scope.allSettled runs children and reports fulfilled and rejected outcomes', async () => {
    const env = new WorkflowTestEnvironment({ workflows: [quick, failing] });
    const parent = defineWorkflow('scoped.group.settled', async (ctx: WorkflowContext) =>
      ctx.cancellationScope(async (scope) => {
        const outcomes = await scope.allSettled([
          scope.child(quick, { args: ['ok'] }),
          scope.child(failing, { args: ['bad'] }),
        ]);
        return outcomes.map((entry) => (entry.status === 'fulfilled' ? entry.value : entry.reason.message));
      }),
    );
    const handle = await env.start(parent);
    assert.deepEqual(await handle.result(), ['quick:ok', 'boom:bad']);
    const replayed = await replay(parent, handle.history());
    assert.equal(replayed.outcome, 'completed');
  });

  test('scope.race and scope.any run children against a timer and inside a shield', async () => {
    const env = new WorkflowTestEnvironment({ workflows: [quick] });
    const parent = defineWorkflow('scoped.group.race', async (ctx: WorkflowContext) =>
      ctx.cancellationScope(async (scope) => {
        const raced = await scope.race({
          child: scope.child(quick, { args: ['r'] }),
          timer: scope.sleep(60),
        });
        const anyResult = await ctx.cancellationShield(() => scope.any({
          child: scope.child(quick, { args: ['y'] }),
          timer: scope.sleep(60),
        }));
        return { racedKey: raced.key, racedValue: raced.value, anyKey: anyResult.key, anyValue: anyResult.value };
      }, { shieldParent: true }),
    );
    const handle = await env.start(parent);
    assert.deepEqual(await handle.result(), {
      racedKey: 'child',
      racedValue: 'quick:r',
      anyKey: 'child',
      anyValue: 'quick:y',
    });
    const replayed = await replay(parent, handle.history());
    assert.equal(replayed.outcome, 'completed');
  });

  test('cancelling a scope cancels try_cancel children and abandons abandon children in scope.all', async () => {
    const outcomes: string[] = [];
    const sleeper = defineWorkflow('scoped.group.sleeper', async (ctx, name: string) => {
      try {
        await ctx.sleep(600);
        outcomes.push(`${name}:done`);
        return `${name}:done`;
      } catch (error) {
        if (error instanceof CancelledError) {
          outcomes.push(`${name}:cancelled`);
        }
        throw error;
      }
    });
    const env = new WorkflowTestEnvironment({ workflows: [sleeper] });

    const parent = defineWorkflow(
      'scoped.group.cancel',
      async (ctx: WorkflowContext) => {
        let scope: ScopeContext | undefined;
        ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
        try {
          await ctx.cancellationScope(async (inner) => {
            scope = inner;
            await inner.all([
              inner.child(sleeper, { args: ['cancel-me'], cancellationPolicy: 'try_cancel' }),
              inner.child(sleeper, { args: ['keep-me'], cancellationPolicy: 'abandon' }),
            ]);
          });
          return 'not-cancelled';
        } catch (error) {
          assert.ok(error instanceof CancelledError, String(error));
          return 'cancelled';
        }
      },
      { signals: [stop] },
    );

    const handle = await env.start(parent);
    await env.sleep(10);
    await handle.signal(stop);
    assert.equal(await handle.result(), 'cancelled');
    await env.sleep(600);
    assert.ok(outcomes.includes('cancel-me:cancelled'), JSON.stringify(outcomes));
    assert.ok(outcomes.includes('keep-me:done'), JSON.stringify(outcomes));
    const replayed = await replay(parent, handle.history());
    assert.equal(replayed.outcome, 'completed');
  });

  test('cancelling a scope waits for wait_cancellation_completed children in scope.all', async () => {
    const log: string[] = [];
    const cleaningChild = defineWorkflow('scoped.group.cleaning', async (ctx, name: string) => {
      try {
        await ctx.sleep(600);
      } catch (error) {
        if (error instanceof CancelledError) {
          await ctx.cancellationShield(() => ctx.sleep(5));
          log.push(`${name}:cleaned`);
        }
        throw error;
      }
    });
    const env = new WorkflowTestEnvironment({ workflows: [cleaningChild] });

    const parent = defineWorkflow(
      'scoped.group.wait-cancel',
      async (ctx: WorkflowContext) => {
        let scope: ScopeContext | undefined;
        ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
        try {
          await ctx.cancellationScope(async (inner) => {
            scope = inner;
            await inner.all([
              inner.child(cleaningChild, { args: ['a'], cancellationPolicy: 'wait_cancellation_completed' }),
              inner.child(cleaningChild, { args: ['b'], cancellationPolicy: 'wait_cancellation_completed' }),
            ]);
          });
          return 'not-cancelled';
        } catch (error) {
          assert.ok(error instanceof CancelledError, String(error));
          log.push('parent:caught');
          return 'cancelled';
        }
      },
      { signals: [stop] },
    );

    const handle = await env.start(parent);
    await env.sleep(10);
    await handle.signal(stop);
    assert.equal(await handle.result(), 'cancelled');
    assert.ok(log.includes('a:cleaned') && log.includes('b:cleaned'), JSON.stringify(log));
    assert.equal(log.at(-1), 'parent:caught', JSON.stringify(log));
    const replayed = await replay(parent, handle.history());
    assert.equal(replayed.outcome, 'completed');
  });

  test('cancelling a scope cancels a child in scope.race', async () => {
    let childCancelled = false;
    const sleeper = defineWorkflow('scoped.race.sleeper', async (ctx) => {
      try {
        await ctx.sleep(600);
        return 'done';
      } catch (error) {
        if (error instanceof CancelledError) {
          childCancelled = true;
        }
        throw error;
      }
    });
    const env = new WorkflowTestEnvironment({ workflows: [sleeper] });

    const parent = defineWorkflow(
      'scoped.race.cancel',
      async (ctx: WorkflowContext) => {
        let scope: ScopeContext | undefined;
        ctx.setSignalHandler(stop, () => scope?.cancel('enough'));
        try {
          await ctx.cancellationScope(async (inner) => {
            scope = inner;
            await inner.race({
              child: inner.child(sleeper, { cancellationPolicy: 'try_cancel' }),
              timer: inner.sleep(600),
            });
          });
          return 'not-cancelled';
        } catch (error) {
          assert.ok(error instanceof CancelledError, String(error));
          return 'cancelled';
        }
      },
      { signals: [stop] },
    );

    const handle = await env.start(parent);
    await env.sleep(10);
    await handle.signal(stop);
    assert.equal(await handle.result(), 'cancelled');
    assert.equal(childCancelled, true);
    const replayed = await replay(parent, handle.history());
    assert.equal(replayed.outcome, 'completed');
  });

  test('cancelling the run reaches children in scope.all and scope.race', async () => {
    for (const shape of ['group', 'race'] as const) {
      let childCancelled = false;
      const sleeper = defineWorkflow(`scoped.run.${shape}.sleeper`, async (ctx) => {
        try {
          await ctx.sleep(600);
          return 'done';
        } catch (error) {
          if (error instanceof CancelledError) {
            childCancelled = true;
          }
          throw error;
        }
      });
      const env = new WorkflowTestEnvironment({ workflows: [sleeper] });

      const parent = defineWorkflow(`scoped.run.${shape}.parent`, async (ctx: WorkflowContext) => {
        await ctx.cancellationScope(async (scope) => {
          if (shape === 'group') {
            await scope.all([
              scope.child(sleeper, { cancellationPolicy: 'try_cancel' }),
              scope.child(sleeper, { cancellationPolicy: 'try_cancel' }),
            ]);
          } else {
            await scope.race({
              child: scope.child(sleeper, { cancellationPolicy: 'try_cancel' }),
              timer: scope.sleep(600),
            });
          }
        });
      });

      const handle = await env.start(parent);
      await env.sleep(10);
      await handle.cancel('stop-run');
      await assert.rejects(handle.result(), (error: unknown) => (error as Error).name === 'WorkflowClosedError');
      assert.equal(childCancelled, true);
      const replayed = await replay(parent, handle.history());
      assert.equal(replayed.outcome, 'failed');
    }
  });
});
