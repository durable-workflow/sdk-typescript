// A message of the first task is handled when the workflow gets to its first
// `await`. If that is ctx.continueAsNew(), the next run's arguments are fixed.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineUpdate, defineWorkflow, replay, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { drive, options } from './support.ts';

const add = defineUpdate<[], number>('add');
const note = defineSignal('note');
const kid = defineWorkflow('kid', async () => 'kid');
const work = defineActivity('work');

const commands = ({ steps }: ActivationResult): Array<Record<string, unknown>> => steps.flatMap((step) => (step.kind === 'command' ? [step.command as Record<string, unknown>] : []));

/** Counts updates and signals, and hands the count on. */
const counter = (first: (ctx: WorkflowContext) => PromiseLike<unknown> | undefined) =>
  defineWorkflow(
    'test.counter',
    async (ctx) => {
      let seen = 0;
      ctx.setUpdateHandler(add, () => ++seen);
      ctx.setSignalHandler(note, () => void ++seen);
      const step = first(ctx);
      if (step !== undefined) {
        await step;
      }
      await ctx.continueAsNew([seen]);
    },
    { updates: [add], signals: [note] },
  );

describe('Messages of the first task and ctx.continueAsNew()', () => {
  test('as the very first step, an update fails so that the caller can send it again', async () => {
    const definition = counter(() => undefined);
    const { results, history } = await drive(definition, [], options(), 'warm', (h) => h.update('add'));
    const [reply, close] = commands(results[0] as ActivationResult);
    assert.deepEqual([reply?.['type'], reply?.['update_id'], reply?.['exception_type'], reply?.['non_retryable']], ['fail_update', 'update-1', 'UpdateNotHandled', false]);
    assert.match(String(reply?.['message']), /send the update again/);
    assert.deepEqual([close?.['type'], close?.['arguments']], ['continue_as_new', [0]]);
    const again = await replay(definition, history.events);
    assert.notEqual(again.outcome, 'nondeterminism', JSON.stringify(again));
    assert.deepEqual(again.steps, []);
  });

  test('a history where the update was answered replays', async () => {
    const definition = counter(() => undefined);
    const { history } = await drive(definition, [], options(), 'warm', (h) => h.update('add'));
    const events = history.events.map((event) => {
      if (event.event_type !== 'UpdateCompleted') {
        return event;
      }
      const { failure_id: _failure, ...payload } = event.payload;
      return { ...event, payload: { ...payload, result: 1 } };
    });
    assert.notDeepEqual(events, history.events);
    const again = await replay(definition, events);
    assert.notEqual(again.outcome, 'nondeterminism', JSON.stringify(again));
    assert.deepEqual(again.steps, []);
  });

  test('after a step, the next run gets what the handlers changed', async () => {
    const definition = counter((ctx) => ctx.historyBudget());
    const { results } = await drive(definition, [], options(), 'warm', (h) => {
      h.update('add');
      h.signal('note');
    });
    const sent = commands(results.at(-1) as ActivationResult);
    assert.equal(sent.find(({ type }) => type === 'complete_update')?.['result'], 1);
    assert.deepEqual(sent.find(({ type }) => type === 'continue_as_new')?.['arguments'], [2]);
  });
});

describe('A race with a group in a scope that is already cancelled', () => {
  const races: Array<[string, (scope: ScopeContext) => PromiseLike<unknown>]> = [
    ['a group of children', (scope) => scope.race({ kids: scope.all([scope.child(kid)]), late: scope.sleep(60) })],
    ['a group of activities', (scope) => scope.race({ late: scope.sleep(60), group: scope.all([scope.activity(work), scope.activity(work)]) })],
    ['any of two groups', (scope) => scope.any({ one: scope.all([scope.child(kid)]), two: scope.all([scope.child(kid)]) })],
  ];
  for (const [name, race] of races) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name}, ${mode}: ends with the cancellation, and the cleanup runs`, async () => {
        const definition = defineWorkflow('test.cancelled-race', async (ctx) => {
          const seen: unknown[] = [];
          await ctx
            .cancellationScope(async (scope) => {
              scope.cancel('enough');
              await scope.sleep(60).catch(() => undefined);
              await race(scope);
            })
            .catch((error: unknown) => seen.push(error instanceof CancelledError || (error instanceof AggregateError && error.errors.every((one) => one instanceof CancelledError))));
          await ctx.activity(work);
          return seen;
        });
        const { results } = await drive(definition, [() => undefined, (h) => h.complete(4, 'undone')], undefined, mode);
        const last = results.at(-1) as Extract<ActivationResult, { outcome: 'completed' }>;
        assert.deepEqual(last.result, [true], JSON.stringify(results));
      });
    }
  }
});
