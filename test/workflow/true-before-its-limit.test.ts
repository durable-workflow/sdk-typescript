// A step makes a condition true, and the condition's time limit is over before a worker has the task. History says
// which came first.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { drive, History, options } from './support.ts';

const work = defineActivity<[], string>('test.work');
const limit = (h: History, at: number): unknown => h.add('TimerFired', { sequence: at, timer_kind: 'condition_timeout' });

/** The workflow waits for a step that sets a flag, beside a condition on the flag at `at`. */
const forms: Record<string, { run: (ctx: WorkflowContext) => PromiseLike<unknown>; sets: (h: History) => unknown; at: number; rest?: (h: History) => unknown }> = {
  'an activity': {
    run: (ctx) => {
      let flag = false;
      const step = ctx.activity(work);
      void step.then(() => (flag = true));
      return ctx.all([step, ctx.condition('flag', () => flag, { timeout: 5 })]).then((all) => all[1]);
    },
    sets: (h) => h.complete(1, 'done'),
    at: 2,
  },
  'a timer': {
    run: (ctx) => {
      let flag = false;
      const step = ctx.sleep(1);
      void step.then(() => (flag = true));
      return ctx.all([step, ctx.condition('flag', () => flag, { timeout: 5 })]).then((all) => all[1]);
    },
    sets: (h) => h.fire(1),
    at: 2,
  },
  'one of two activities': {
    run: (ctx) => {
      let flag = false;
      const step = ctx.activity(work);
      void step.then(() => (flag = true));
      return ctx.all([step, ctx.activity(work), ctx.condition('flag', () => flag, { timeout: 5 })]).then((all) => all[2]);
    },
    sets: (h) => h.complete(1, 'done'),
    at: 3,
    rest: (h) => h.complete(2, 'done'),
  },
};

for (const mode of ['warm', 'cold'] as const) {
  describe(`a condition that a step makes true before its time limit (${mode})`, () => {
    for (const [name, { run, sets, at, rest }] of Object.entries(forms)) {
      const workflow = defineWorkflow('test.true-before-its-limit', async (ctx) => await run(ctx)) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
      const answer = async (ends: (h: History) => void): Promise<unknown> => {
        const { results } = await drive(workflow, [ends, ...(rest === undefined ? [] : [(h: History) => void rest(h)])], options(), mode, undefined, new History({ whole: true }));
        assert.ok(results.every((result) => !('steps' in result) || !JSON.stringify(result.steps).includes('resolve_condition_wait')), 'the wait is over, so nothing names it');
        const last = results.at(-1);
        return last?.outcome === 'completed' ? last.result : last;
      };
      test(`${name}, then the limit: true`, async () => {
        assert.equal(await answer((h) => { sets(h); limit(h, at); }), true);
      });
      test(`the limit, then ${name}: false`, async () => {
        assert.equal(await answer((h) => { limit(h, at); sets(h); }), false);
      });
    }

    test('a race of two steps, and two steps that write the same variable, go by history', async () => {
      const workflow = defineWorkflow('test.order', async (ctx) => {
        let last = '';
        const [a, b] = [ctx.activity(work), ctx.sleep(1)];
        void a.then(() => (last = 'activity'));
        void b.then(() => (last = 'timer'));
        await ctx.all([a, b]);
        return last;
      }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
      for (const [ends, expected] of [
        [(h: History) => void h.complete(1, 'done').fire(2), 'timer'],
        [(h: History) => void h.fire(2).complete(1, 'done'), 'activity'],
      ] as const) {
        const { results } = await drive(workflow, [ends], options(), mode);
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : last, expected);
      }
    });
  });
}
