// A signal that the Server accepted while a run's last task ran. If that task
// recorded a step, the handler runs only after the workflow has returned.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { History, options } from './support.ts';

const work = defineActivity<[string], string>('work');
const stop = defineSignal('stop');

const handlers: Record<string, (ctx: WorkflowContext, scope: ScopeContext, seen: string[]) => unknown> = {
  'cancels a scope': (_ctx, scope) => scope.cancel('stop'),
  'starts an activity': (ctx) => void ctx.activity(work, 'late'),
  'awaits an activity': async (ctx) => {
    await ctx.activity(work, 'late');
  },
  'starts a timer': (ctx) => void ctx.sleep(5),
  throws: () => {
    throw new Error('late');
  },
};

describe('a handler that runs after the workflow has returned', () => {
  for (const [what, handler] of Object.entries(handlers)) {
    test(`and ${what} doesn't stop the run`, async () => {
      const unhandled: unknown[] = [];
      const note = (error: unknown): void => void unhandled.push(error);
      process.on('unhandledRejection', note);
      const seen: string[] = [];
      const definition = defineWorkflow(
        'test.late-handler',
        async (ctx: WorkflowContext) => {
          const result = await ctx.cancellationScope(async (scope) => {
            ctx.setSignalHandler(stop, () => {
              seen.push('stop');
              return handler(ctx, scope, seen) as undefined;
            });
            return await scope.activity(work, 'a');
          });
          await ctx.sideEffect(() => 1);
          return result;
        },
        { signals: [stop] },
      );
      const history = new History({ whole: true });
      const activate = async (): Promise<ActivationResult> => {
        const start = history.handOut();
        const run = new WorkflowRun(definition, options());
        try {
          return await run.activate(structuredClone(history.events), start);
        } finally {
          run.dispose();
        }
      };
      try {
        history.record((await activate()).steps);
        history.complete(2, 'done');
        const last = await activate();
        assert.equal(last.outcome, 'completed');
        // The Server refuses the end of a run that has an unread signal, and records the task's steps.
        history.signal('stop');
        history.record(last.steps.filter((step) => step.kind !== 'command' || step.command.type !== 'complete_workflow'));
        const result = await activate();
        assert.deepEqual([result.outcome, result.outcome === 'completed' && result.result], ['completed', 'done'], JSON.stringify(result));
        assert.deepEqual(seen, ['stop']);
        await new Promise((resolve) => setImmediate(resolve));
        assert.deepEqual(unhandled, []);
      } finally {
        process.off('unhandledRejection', note);
      }
    });
  }
});
