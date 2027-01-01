// Both members of a race end before a worker delivers the cancellation at the
// race. The workflow sees the cancellation there and neither end, in the task
// that delivers and in every replay.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type DurablePromise, replay, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const go = defineSignal<[]>('test.go');
const other = defineSignal<[]>('test.other');
let sent = false;
const work = defineActivity<[string], string>('test.work');
const child = defineWorkflow('test.child', async () => 'child');

interface Race {
  members: (scope: WorkflowContext) => [DurablePromise<unknown>, DurablePromise<unknown>];
  /** How each member ends. The first one wins. */
  ends: [(history: History, at: number) => unknown, (history: History, at: number) => unknown];
  outcome?: 'failed';
  /** How many steps the first member is. */
  span?: number;
  /** A wait that lost is cancelled with its scope. Any other member keeps its end. */
  loser?: 'cancelled';
}

const timesOut = (h: History, at: number): unknown => h.add('TimerFired', { sequence: at, timer_kind: 'condition_timeout' });
const races: Record<string, Race> = {
  'an activity and a timer': { members: (scope) => [scope.activity(work, 'raced'), scope.sleep(5)], ends: [(h, at) => h.complete(at, 'done'), (h, at) => h.fire(at)] },
  'an activity that fails and a timer': { members: (scope) => [scope.activity(work, 'raced'), scope.sleep(5)], ends: [(h, at) => h.fail(at, 'broken', { non_retryable: true }), (h, at) => h.fire(at)], outcome: 'failed' },
  'a child that fails and a condition': { members: (scope) => [scope.child(child), scope.condition('never', () => false, { timeout: 5 })], ends: [(h, at) => h.childFailed(at, 'broken', 'Error'), timesOut], outcome: 'failed', loser: 'cancelled' },
  'a child and a condition that comes true': { members: (scope) => [scope.child(child), scope.condition('sent', () => sent)], ends: [(h, at) => h.childCompleted(at, 'child'), (h) => h.signal('test.go')], loser: 'cancelled' },
  'a child and a signal': { members: (scope) => [scope.child(child), scope.waitForSignal(other)], ends: [(h, at) => h.childCompleted(at, 'child'), (h) => h.signal('test.other')], loser: 'cancelled' },
  'children and a timer': { members: (scope) => [scope.all([scope.child(child), scope.child(child)]), scope.sleep(5)], ends: [(h, at) => h.childCompleted(at, 'one').childCompleted(at + 1, 'two'), (h, at) => h.fire(at)], span: 2 },
  'a timer and an activity': { members: (scope) => [scope.sleep(5), scope.activity(work, 'raced')], ends: [(h, at) => h.fire(at), (h, at) => h.complete(at, 'done')] },
};

/** What the workflow hears from a wait. */
const heard = (wait: PromiseLike<unknown>): PromiseLike<string> => wait.then(() => 'ended', (error: unknown) => (error instanceof CancelledError ? 'cancelled' : 'failed'));

describe('A race that is over before a cancellation is delivered there', () => {
  for (const [name, { members, ends, outcome = 'completed', span = 1, loser = 'ended' }] of Object.entries(races)) {
    /** Both members end. The first one is at `at`. */
    const over = (h: History, at: number): void => {
      ends[0](h, at);
      h.resolve(at, outcome);
      ends[1](h, at + span);
    };
    for (const mode of ['warm', 'cold'] as const) {
      const check = async (body: (ctx: WorkflowContext, hear: (what: string, wait: PromiseLike<unknown>) => Promise<void>) => Promise<void>, script: Array<(h: History) => unknown>, expected: string[]): Promise<void> => {
        const definition = defineWorkflow('test.race-over', async (ctx) => {
          const seen: string[] = [];
          sent = false;
          ctx.setSignalHandler(go, () => {
            sent = true;
          });
          await body(ctx, async (what, wait) => {
            seen.push(`${what} ${await heard(wait)}`);
          });
          return seen;
        }, { signals: [go, other] });
        const { results, history } = await drive(definition, script, undefined, mode);
        for (const result of [results.at(-1), await replay(definition, history.events)]) {
          assert.deepEqual(result?.outcome === 'completed' ? result.result : result, expected);
        }
      };

      test(`${name}, in a cancelled scope (${mode})`, async () => {
        await check(
          async (ctx, hear) => {
            let lost: DurablePromise<unknown> | undefined;
            const scope = ctx.cancellationScope(async (inner) => {
              inner.cancel('stop');
              const [first, second] = members(inner);
              lost = second;
              await hear('race', inner.race({ first, second }));
              await ctx.cancellationShield(() => hear('loser', second));
              await inner.sleep(1);
            });
            await hear('scope', scope);
            await hear('loser again', lost as DurablePromise<unknown>);
            await ctx.activity(work, 'after');
          },
          // The scope is opened at 1 and cancelled at 2. The delivery takes the number after the race.
          [(h) => over(h, 3), (h) => h.complete(5 + span, 'after')],
          ['race cancelled', `loser ${loser}`, 'scope cancelled', `loser again ${loser}`],
        );
      });

      test(`${name}, in a cancelled run (${mode})`, async () => {
        await check(
          async (ctx, hear) => {
            const [first, second] = members(ctx);
            await hear('race', ctx.race({ first, second }));
            await ctx.activity(work, 'after');
          },
          [(h) => over(h.requestRunCancellation('stop'), 1), (h) => h.complete(3 + span, 'after')],
          ['race cancelled'],
        );
      });
    }
  }
});
