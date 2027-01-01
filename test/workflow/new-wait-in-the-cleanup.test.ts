// A condition or a signal loses its race, and the workflow waits for it again.
// The run is cancelled during that wait. The cleanup, in a shield, can wait for
// it once more, and gets a new wait with a new limit.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { CancelledError, type ConditionOptions, defineSignal, defineWorkflow, type DurablePromise, replay, type WorkflowContext } from '../../src/index.ts';
import { drive, type History } from './support.ts';

const child = defineWorkflow('test.child', async () => 'child');
const go = defineSignal<[]>('test.go');
const stop = defineSignal<[]>('test.stop');
let sent = false;

const heard = (wait: PromiseLike<unknown>): PromiseLike<unknown> => wait.then((value) => value, (error: unknown) => (error instanceof CancelledError ? 'cancelled' : error));

const won = (h: History, at: number): History => h.childCompleted(at, 'child').resolve(at);

const waits: Record<string, { begin: (scope: WorkflowContext, options: ConditionOptions) => DurablePromise<unknown>; handler: boolean; opens: string; value: unknown }> = {
  condition: { begin: (scope, options) => scope.condition('go', () => sent, options), handler: true, opens: 'open_condition_wait', value: true },
  signal: { begin: (scope) => scope.waitForSignal(go), handler: false, opens: 'open_signal_wait', value: [] },
};

describe('A wait that lost its race, and begins again', () => {
  for (const [name, { begin, handler, opens, value }] of Object.entries(waits)) {
    for (const mode of ['warm', 'cold'] as const) {
      const check = async (body: (ctx: WorkflowContext, hear: (wait: PromiseLike<unknown>) => Promise<void>) => Promise<void>, script: Array<(h: History) => unknown>, expected: unknown[], opened: number): Promise<void> => {
        const definition = defineWorkflow('test.again', async (ctx) => {
          const seen: unknown[] = [];
          sent = false;
          if (handler) {
            ctx.setSignalHandler(go, () => {
              sent = true;
            });
          }
          await body(ctx, async (wait) => {
            seen.push(await heard(wait));
          });
          return seen;
        }, { signals: [go, stop] });
        const { results, history } = await drive(definition, script, undefined, mode);
        for (const result of [results.at(-1), await replay(definition, history.events)]) {
          assert.deepEqual(result?.outcome === 'completed' ? result.result : result, expected);
        }
        const commands = results.flatMap(({ steps }) => steps).filter((step) => step.kind === 'command' && step.command.type === opens);
        assert.equal(commands.length, opened);
      };
      /** The race, which the child wins. */
      const race = async (scope: WorkflowContext): Promise<{ lost: DurablePromise<unknown> }> => {
        const first = scope.child(child);
        const lost = begin(scope, { timeout: 60 });
        await scope.race({ first, lost });
        return { lost };
      };

      test(`a ${name} gets a new wait in the cleanup of a cancelled run (${mode})`, async () => {
        await check(
          async (ctx, hear) => {
            const { lost } = await race(ctx);
            await hear(lost);
            await ctx.cancellationShield(() => hear(lost));
            await hear(lost);
          },
          [(h) => won(h, 1), (h) => h.requestRunCancellation('stop'), (h) => h.signal('test.go')],
          ['cancelled', value, value],
          3,
        );
      });

      test(`a ${name} gives the cancellation of its scope again (${mode})`, async () => {
        await check(
          async (ctx, hear) => {
            let again: DurablePromise<unknown> | undefined;
            await hear(
              ctx.cancellationScope(async (scope) => {
                const { lost } = await race(scope);
                again = lost;
                ctx.setSignalHandler(stop, () => scope.cancel('stop'));
                await hear(lost);
                await ctx.cancellationShield(() => hear(lost));
                await scope.sleep(1);
              }),
            );
            await hear(again as DurablePromise<unknown>);
          },
          [(h) => won(h, 2), (h) => h.signal('test.stop'), () => undefined],
          ['cancelled', 'cancelled', 'cancelled', 'cancelled'],
          2,
        );
      });

      if (name === 'condition') {
        test(`the new wait has a new limit (${mode})`, async () => {
          await check(
            async (ctx, hear) => {
              const { lost } = await race(ctx);
              await hear(lost);
              await ctx.cancellationShield(() => hear(lost));
            },
            [
              (h) => won(h, 1),
              (h) => h.requestRunCancellation('stop'),
              // The limit of the wait before it changes nothing.
              (h) => h.add('TimerFired', { sequence: 3, timer_kind: 'condition_timeout' }),
              (h) => h.add('TimerFired', { sequence: 4, timer_kind: 'condition_timeout' }),
            ],
            ['cancelled', false],
            3,
          );
        });
      }
    }
  }
});
