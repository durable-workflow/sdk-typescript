// A replay takes time in proportion to the length of the history: however long
// that is, the engine reads each event about as many times.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, type HistoryEvent, WorkflowRun, type WorkflowContext } from '../../src/index.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[], string>('work');
const go = defineSignal<[number]>('go');
const add = defineUpdate<[number], number>('add');

/** Repeats something `count` times, with one workflow task for each. */
type Repeats = { body: (ctx: WorkflowContext, count: number) => Promise<unknown>; next: (history: History, task: number) => unknown };

const finish = (history: History): unknown => history.complete(history.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number, 'done');
const times = async (count: number, step: (index: number) => PromiseLike<unknown>): Promise<void> => {
  for (let index = 0; index < count; index++) {
    await step(index);
  }
};

const CASES: Record<string, Repeats> = {
  activities: { body: (ctx, count) => times(count, () => ctx.activity(work)), next: finish },
  races: {
    body: (ctx, count) => times(count, () => ctx.race({ work: ctx.activity(work), late: ctx.sleep(60) })),
    next: (history) => {
      finish(history);
      history.resolve(history.events.findLast(({ event_type: type }) => type === 'ActivityScheduled')?.payload['sequence'] as number);
    },
  },
  'cancellation scopes': { body: (ctx, count) => times(count, () => ctx.cancellationScope((scope) => scope.activity(work))), next: finish },
  'signals waited for': { body: (ctx, count) => times(count, () => ctx.waitForSignal(go)), next: (history, task) => history.signal('go', [task]) },
  'signals through a handler': {
    body: async (ctx, count) => {
      let seen = 0;
      ctx.setSignalHandler(go, () => {
        seen++;
      });
      await times(count, (index) => ctx.condition('next', () => seen > index));
    },
    next: (history, task) => history.signal('go', [task]),
  },
  updates: {
    body: async (ctx, count) => {
      let seen = 0;
      ctx.setUpdateHandler(add, () => ++seen);
      await times(count, (index) => ctx.condition('next', () => seen > index));
    },
    next: (history, task) => history.update('add', [task]),
  },
  'stream messages': {
    body: (ctx, count) => {
      const orders = ctx.messageStream('orders');
      return times(count, () => orders.receiveOne());
    },
    next: (history, task) => history.message('orders', `message-${task}`, task + 1, [task]),
  },
  'a long cleanup': {
    body: (ctx, count) => ctx.cancellationShield(() => times(count, () => ctx.activity(work))),
    next: (history, task) => {
      if (task === 0) {
        history.requestRunCancellation('stop');
      }
      finish(history);
    },
  },
};

/** How often a cold replay of `count` repetitions reads the type of an event, on average. */
async function reads({ body, next }: Repeats, count: number): Promise<number> {
  const definition = defineWorkflow('test.reads', (ctx) => body(ctx, count), { signals: [go], updates: [add] });
  const { history } = await drive(
    definition,
    Array.from({ length: count }, (_, task) => (recorded: History) => next(recorded, task)),
  );
  let read = 0;
  const events = history.events.map((event): HistoryEvent => {
    const type = event.event_type;
    return Object.defineProperty({ ...event }, 'event_type', {
      enumerable: true,
      get: () => {
        read++;
        return type;
      },
    });
  });
  const run = new WorkflowRun(definition, options());
  const { outcome } = await run.activate(events);
  run.dispose();
  assert.equal(outcome, 'completed');
  return read / events.length;
}

describe('A cold replay reads each event as often in a long history as in a short one', () => {
  for (const [name, repeats] of Object.entries(CASES)) {
    test(name, async () => {
      const [short, long] = [await reads(repeats, 20), await reads(repeats, 200)];
      assert.ok(long < short * 1.1, `${short.toFixed(1)} reads for each event after 20 repetitions, ${long.toFixed(1)} after 200`);
    });
  }
});
