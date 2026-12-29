// A workflow starts a step in a scope, leaves the scope, and waits for the
// step somewhere else: outside of every scope, in another scope or in a shield.
// The scope's own cancel() reaches the step there, also in a cancelled run.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineWorkflow, replay, type Step, type WorkflowContext, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');

interface Started {
  readonly step: PromiseLike<unknown>;
}

/** Starts a timer in a scope that the workflow cancels, and leaves the scope. The shield gives the run's cancellation time to arrive. */
const startAndLeave = (ctx: WorkflowContext, inScope: WorkflowContext = ctx): Promise<Started> =>
  inScope.cancellationScope(async (scope) => {
    const step = scope.sleep(600);
    step.ignore();
    await ctx.cancellationShield(() => ctx.sleep(1));
    scope.cancel('enough');
    return { step }; // in an object, so that leaving the scope doesn't wait for it
  }) as Promise<Started>;

/** Waits for the step in `at`, cleans up, and goes on until the run's cancellation. */
async function finish(ctx: WorkflowContext, at: WorkflowContext, wait: () => PromiseLike<unknown>): Promise<string> {
  try {
    await wait();
  } catch (error) {
    assert.ok(error instanceof CancelledError);
    await ctx.cancellationShield(() => ctx.activity(work, 'step'));
  }
  try {
    await at.sleep(700);
  } catch (error) {
    await ctx.cancellationShield(() => ctx.activity(work, 'run'));
    throw error;
  }
  return 'done';
}

const places: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
  'outside of every scope': async (ctx) => {
    const { step } = await startAndLeave(ctx);
    return await finish(ctx, ctx, () => step);
  },
  'in another scope': async (ctx) => {
    const { step } = await startAndLeave(ctx);
    return await ctx.cancellationScope((scope) => finish(ctx, scope, () => step));
  },
  'in a shield': async (ctx) => {
    const { step } = await startAndLeave(ctx);
    return await finish(ctx, ctx, () => ctx.cancellationShield(() => step));
  },
  'in a shield in the scope around': (ctx) =>
    ctx.cancellationScope(async (outer) => {
      const { step } = await startAndLeave(ctx, outer);
      return await finish(ctx, outer, () => ctx.cancellationShield(() => step));
    }),
};

interface Outside {
  readonly runCancelled?: boolean;
  readonly cold?: boolean;
  /** The worker is lost whenever the Server has prepared a scope's delivery. Another one goes on. */
  readonly lost?: boolean;
}

/** Runs the workflow. Ends every step but the long timers, which only a cancellation stops. */
async function play(body: (ctx: WorkflowContext) => Promise<unknown>, { runCancelled = false, cold = false, lost = false }: Outside): Promise<{ history: History; asked: string[]; end: string }> {
  const definition = defineWorkflow('test.left', body);
  const history = new History({ whole: true });
  const asked: string[] = [];
  let opened = 0;
  let prepared = false;
  const record = (step: object): void => {
    history.record([{ kind: 'route', ...step } as Step]);
  };
  const routes: WorkflowTaskRoutes = {
    ...stubRoutes(),
    openScope: (request) => {
      const scope_id = `scope-${++opened}`;
      asked.push('open');
      record({ route: 'cancellation-scopes/open', scope_id, ...request });
      return { scope_id };
    },
    checkpoint: (request) => {
      const commands = request.commands.map((command, index) => ({ sequence: request.start_sequence + index, command }));
      record({ route: 'cancellation-scopes/checkpoint', ...request, commands });
    },
    deliverScope: (request) => {
      asked.push('scope');
      if (lost && !prepared) {
        prepared = true;
        history.prepareDelivery(request.scope_id, request);
        throw new Error('the worker is lost');
      }
      if (prepared) {
        prepared = false;
        history.deliverPrepared(request.scope_id);
      } else {
        record({ route: 'cancellation-scopes/deliver', ...request });
      }
      return { delivered: true };
    },
    deliverRunCancellation: (request) => {
      asked.push('run');
      // As the Server refuses the exit of a scope whose delivery it only prepared.
      assert.ok(request.call_kind !== 'cancellation_scope' || history.events.some(({ event_type: type }) => type === 'CancellationScopeDelivered'), 'cancellation_delivery_not_eligible');
      record({ route: 'deliver-cancellation', ...request });
      return { delivered: true };
    },
    recordedSince: (known) => history.events.slice(known),
  };
  let run: WorkflowRun | null = null;
  try {
    for (let task = 0; task < 20; task++) {
      asked.push('task');
      const start = history.handOut();
      run ??= new WorkflowRun(definition, options({ routes }));
      let result: ActivationResult;
      try {
        result = await run.activate(history.events.slice(), start);
      } catch (error) {
        assert.equal((error as Error).message, 'the worker is lost');
        run.dispose();
        run = null;
        continue;
      }
      assert.ok(['open', 'completed', 'failed'].includes(result.outcome), JSON.stringify(result));
      history.record(result.steps.filter((step) => step.kind !== 'route'));
      const again = await replay(definition, history.events);
      assert.equal(again.outcome, result.outcome, JSON.stringify(again));
      if (result.outcome !== 'open') {
        return { history, asked, end: result.outcome };
      }
      if (cold) {
        run.dispose();
        run = null;
      }
      if (task === 0 && runCancelled) {
        history.requestRunCancellation('stop');
      }
      const ended = new Set(history.events.filter(({ event_type: type }) => /^(TimerFired|TimerCancelled|ActivityCompleted)$/.test(type)).map(({ payload }) => payload['sequence']));
      // A cancellation stops the scope's step, and the last timer too if the run's own is still to come.
      const stays = [600, ...(runCancelled && !asked.includes('run') ? [700] : [])];
      const next = history.events.find(({ event_type: type, payload }) => !ended.has(payload['sequence']) && (type === 'ActivityScheduled' || (type === 'TimerScheduled' && !stays.includes(payload['delay_seconds'] as number))));
      if (next !== undefined) {
        const sequence = next.payload['sequence'] as number;
        next.event_type === 'TimerScheduled' ? history.fire(sequence) : history.complete(sequence, 'done');
      }
    }
  } finally {
    run?.dispose();
  }
  return { history, asked, end: 'stands still' };
}

const cleanups = (history: History): number => history.events.filter(({ event_type: type }) => type === 'ActivityScheduled').length;

describe('The step of a scope that the workflow has left, awaited', () => {
  for (const [place, body] of Object.entries(places)) {
    for (const runCancelled of [false, true]) {
      for (const cold of [false, true]) {
        test(`${place}, ${runCancelled ? 'the run cancelled first' : 'the scope cancelled'}, ${cold ? 'cold' : 'warm'}`, async () => {
          const { history, asked, end } = await play(body, { runCancelled, cold });
          // The Server offers no other task after the one that opens the second scope, so that one delivers.
          assert.equal(asked[asked.indexOf('scope') - 1], place === 'in another scope' ? 'open' : 'task');
          assert.equal(asked.includes('run'), runCancelled);
          // Outside of every scope, one error stands for both cancellations.
          const apart = runCancelled && place !== 'outside of every scope';
          assert.equal(end, apart ? 'failed' : 'completed');
          assert.equal(cleanups(history), apart ? 2 : 1);
        });
      }
    }

    test(`${place}, the run cancelled first, and the worker lost during each delivery`, async () => {
      const { asked, end } = await play(body, { runCancelled: true, lost: true });
      assert.equal(asked.filter((what) => what === 'scope').length, place.includes('scope around') || place === 'in another scope' ? 4 : 2);
      assert.ok(asked.includes('run'));
      assert.notEqual(end, 'stands still');
    });
  }

  test('while a shield in the scope runs: the cancellation waits for the end of the shield', async () => {
    let seen: string[] = [];
    const { end } = await play(
      async (ctx) => {
        seen = [];
        await ctx
          .cancellationScope(async (scope) => {
            const step = scope.sleep(600);
            step.ignore();
            await scope.sleep(1);
            scope.cancel('enough');
            await ctx.cancellationShield(async () => {
              seen.push(await ctx.activity(work, 'in the shield'));
            });
            await step;
          })
          .catch((error: unknown) => seen.push((error as Error).name));
      },
      {},
    );
    assert.equal(end, 'completed');
    assert.deepEqual(seen, ['done', 'CancelledError']);
  });
});
