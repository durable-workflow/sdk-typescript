// A step makes a condition true, and the condition's time limit is over before a worker has the task. History says
// which came first.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { decodeTestEnvelopes, drive, History, options } from './support.ts';

const work = defineActivity<[], string>('test.work');
const say = defineActivity<[string], string>('test.say');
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

    // "cold" replays the whole history in each task, so both modes together say that a replay gives the same as the run.
    for (const kind of ['signal', 'update'] as const) {
      const go = defineSignal<unknown[]>('test.go');
      const note = defineUpdate<[], string>('test.note');
      const send = (h: History): unknown => (kind === 'signal' ? h.signal('test.go') : h.update('test.note'));
      /** What the condition gives, how many messages the workflow has then, and the result of a step after it. */
      const workflow = (needs: 'step' | 'message') =>
        defineWorkflow('test.messages', async (ctx) => {
          let [flag, messages] = [false, 0];
          ctx.setSignalHandler(go, () => { messages += 1; });
          ctx.setUpdateHandler(note, () => { messages += 1; return 'noted'; });
          const step = ctx.activity(work);
          void step.then(() => (flag = true));
          const condition = ctx.condition('either', () => (needs === 'step' ? flag : messages > 0), { timeout: 5 });
          let seen: unknown[] = [];
          void condition.then((isTrue) => (seen = [isTrue, messages]));
          await ctx.all([step, condition]);
          return [...seen, await ctx.activity(work)];
        }, { signals: [go], updates: [note] }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
      const give = async (needs: 'step' | 'message', ...ends: Array<(h: History) => void>): Promise<unknown> => {
        const { results } = await drive(workflow(needs), [...ends, (h) => void h.complete(3, 'after')], options(), mode, undefined, new History({ whole: true }));
        const last = results.at(-1);
        return last?.outcome === 'completed' ? last.result : last;
      };
      test(`a step, the limit, then ${kind}: true, and the workflow has the message`, async () => {
        assert.deepEqual(await give('step', (h) => { h.complete(1, 'done'); limit(h, 2); send(h); }), [true, 1, 'after']);
      });
      test(`the limit, a step, then ${kind}: false, and the workflow has the message`, async () => {
        assert.deepEqual(await give('step', (h) => { limit(h, 2); h.complete(1, 'done'); send(h); }), [false, 1, 'after']);
      });
      test(`the limit, then ${kind} that would make it true: false, and the workflow has the message`, async () => {
        assert.deepEqual(await give('message', (h) => { h.complete(1, 'done'); limit(h, 2); send(h); }), [false, 1, 'after']);
      });
      test(`the limit, then ${kind} in the next task: false, and the workflow has the message`, async () => {
        assert.deepEqual(await give('message', (h) => limit(h, 2), send, (h) => { h.complete(1, 'done'); }), [false, 1, 'after']);
      });
      test(`${kind}, then the limit in the next task: true`, async () => {
        assert.deepEqual(await give('message', send, (h) => { h.complete(1, 'done'); }), [true, 1, 'after']);
      });

      // Two limits, `1` and `2`, and the message `m`, in the order of history. `|` ends a task. Each condition gives
      // what it was at its own limit, beside the number of messages that the workflow had then.
      for (const [order, expected] of Object.entries({
        '1 2 m': '1:false:0 2:false:1',
        '1 2 | m': '1:false:0 2:false:0',
        '1 | 2 m': '1:false:0 2:false:1',
        '1 | 2 | m': '1:false:0 2:false:0',
        '1 m 2': '1:false:1 2:true:1',
        '1 m | 2': '1:false:1 2:true:1',
        '1 | m 2': '1:false:1 2:true:1',
        '1 | m | 2': '1:false:1 2:true:1',
        'm 1 2': '1:true:1 2:true:1',
      })) {
        test(`two limits and ${kind}: ${order}`, async () => {
          const two = defineWorkflow('test.two-limits', async (ctx) => {
            let messages = 0;
            const seen: string[] = [];
            ctx.setSignalHandler(go, () => { messages += 1; });
            ctx.setUpdateHandler(note, () => { messages += 1; return 'noted'; });
            const conditions = [1, 2].map((n) => ctx.condition(`condition ${n}`, () => messages > 0, { timeout: 5 }));
            conditions.forEach((condition, index) => void condition.then((isTrue) => seen.push(`${index + 1}:${isTrue}:${messages}`)));
            await ctx.all(conditions);
            await ctx.activity(say, seen.join(' '));
            return seen.join(' ');
          }, { signals: [go], updates: [note] }) as unknown as WorkflowDefinition<readonly unknown[], unknown>;
          const tasks = order.split(' | ').map((events) => (h: History) => {
            for (const event of events.split(' ')) {
              if (event === 'm') {
                send(h);
                h.handOut(); // The Server applies the message here, before what follows.
              } else {
                limit(h, Number(event));
              }
            }
          });
          const { results, history } = await drive(two, [...tasks, (h) => void h.complete(3, 'done')], options(), mode, undefined, new History({ whole: true }));
          const [first, replayed] = [history.events.find((event) => event.event_type === 'ActivityScheduled'), results.at(-1)];
          assert.ok(JSON.stringify(decodeTestEnvelopes(first?.payload)).includes(expected), 'what the run gave the step');
          assert.equal(replayed?.outcome === 'completed' ? replayed.result : replayed, expected);
        });
      }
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
