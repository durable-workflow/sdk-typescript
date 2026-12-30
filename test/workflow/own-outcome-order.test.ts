// A service call's admission and the outcome of a signal to another workflow
// are recorded by the task that sends the step. The next task goes on from
// them, often without recording anything. A message that comes later must not
// change its place in a replay then.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineServiceOperation, defineSignal, defineWorkflow, replay, type WorkflowContext } from '../../src/index.ts';
import { drive } from './support.ts';

const note = defineSignal<[string]>('test.note');
const open = defineServiceOperation<[], string>('test', 'desk', 'open');

const calls: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
  'startServiceOperation()': (ctx) => ctx.startServiceOperation(open),
  'signalExternalWorkflow()': (ctx) => ctx.signalExternalWorkflow('other', note, 'told'),
};

describe('a workflow goes on behind a step that its own task settled, and then waits for a timer', () => {
  for (const [name, call] of Object.entries(calls)) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name}: a later signal keeps its place in a replay, ${mode}`, async () => {
        let seen: string[] = [];
        const definition = defineWorkflow(
          'test.own-outcome',
          async (ctx) => {
            const order: string[] = (seen = []);
            ctx.setSignalHandler(note, (what) => void order.push(what));
            const timer = ctx.sleep(5);
            timer.ignore();
            await call(ctx);
            order.push('called');
            await timer;
            await ctx.sleep(1);
          },
          { signals: [note] },
        );
        const { history } = await drive(definition, [(h) => h.signal('test.note', ['first']), (h) => h.signal('test.note', ['second']), (h) => h.fire(1)], undefined, mode);
        const live = seen;
        assert.equal((await replay(definition, history.events)).outcome, 'open');
        assert.deepEqual(live, seen);
        assert.equal(live.length, 3);
      });
    }
  }
});
