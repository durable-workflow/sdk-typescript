// One member of a `cancel_remaining` group fails, and the Server cancels the
// others, before a worker delivers the cancellation at the group. The workflow
// sees that cancellation there, and nothing interrupts its cleanup.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { CancelledError, defineActivity, defineWorkflow, type DurablePromise, replay, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const child = defineWorkflow('test.child', async () => 'child');

/** How another member starts, and what the Server records when it cancels it with the group. */
const others: Record<string, [start: (scope: WorkflowContext) => DurablePromise<unknown>, cancelled: string]> = {
  'an activity': [(scope) => scope.activity(work, 'other'), 'ActivityCancelled'],
  'a timer': [(scope) => scope.sleep(600), 'TimerCancelled'],
  'a condition': [(scope) => scope.condition('never', () => false), 'ConditionWaitCancelled'],
  'a child': [(scope) => scope.child(child), 'ChildRunCancelled'],
};

describe('A group that failed before a cancellation is delivered there', () => {
  for (const [name, [start, cancelled]] of Object.entries(others)) {
    for (const first of [true, false]) {
      const order = first ? `a child that fails, then ${name}` : `${name}, then a child that fails`;
      /** The group begins at `at`. */
      const fail = (h: History, at: number): void => {
        h.childFailed(first ? at : at + 1, 'broken', 'Error');
        h.add(cancelled, { sequence: first ? at + 1 : at, parallel_group_cancellation: { policy: 'cancel_remaining', failed_member_index: first ? 0 : 1 } });
      };
      const group = async (ctx: WorkflowContext, scope: WorkflowContext, seen: string[]): Promise<void> => {
        const members = first ? [() => scope.child(child), () => start(scope)] : [() => start(scope), () => scope.child(child)];
        try {
          await scope.all(members.map((begin) => begin()), { onFailure: 'cancel_remaining' });
        } catch (error) {
          seen.push(error instanceof CancelledError ? `cancelled: ${String(error.reason)}` : String(error));
          await ctx.cancellationShield(async () => {
            await scope.activity(work, 'cleanup');
            seen.push('cleaned up');
          });
        }
      };
      for (const mode of ['warm', 'cold'] as const) {
        const check = async (body: (ctx: WorkflowContext, seen: string[]) => Promise<void>, script: Array<(h: History) => unknown>): Promise<void> => {
          const definition = defineWorkflow('test.failed-group', async (ctx) => {
            const seen: string[] = [];
            await body(ctx, seen);
            return seen;
          });
          const { results, history } = await drive(definition, script, undefined, mode);
          for (const result of [results.at(-1), await replay(definition, history.events)]) {
            assert.deepEqual(result?.outcome === 'completed' ? result.result : result, ['cancelled: stop', 'cleaned up']);
          }
        };

        test(`${order}, in a cancelled scope (${mode})`, async () => {
          await check(
            async (ctx, seen) => {
              await ctx.cancellationScope(async (scope) => {
                scope.cancel('stop');
                await group(ctx, scope, seen);
              });
            },
            // The scope is opened at 1 and cancelled at 2.
            [(h) => fail(h, 3), (h) => h.complete(5, 'done')],
          );
        });

        test(`${order}, in a cancelled run (${mode})`, async () => {
          await check((ctx, seen) => group(ctx, ctx, seen), [(h) => fail(h.requestRunCancellation('stop'), 1), (h) => h.complete(3, 'done')]);
        });
      }
    }
  }
});
