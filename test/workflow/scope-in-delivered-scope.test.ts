// A workflow opens a scope in a cancelled scope, and a step of the cancelled
// scope ends before the next task. That task delivers the cancellation at the
// step first. The Server opens no scope in one whose cancellation was
// delivered, so the new scope and what is in it are never sent.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');

describe('a scope opens in a cancelled scope whose step has just ended', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, shieldParent, expected] of [
      ['a plain scope is cancelled too', false, 'step CancelledError, inner CancelledError, behind CancelledError'],
      ['one with shieldParent opens outside', true, 'step CancelledError, inner done, behind CancelledError'],
    ] as const) {
      test(`${name} (${mode})`, async () => {
        const definition = defineWorkflow('test.scope-in-delivered', async (ctx) => {
          const seen: string[] = [];
          const note = async (what: string, step: PromiseLike<unknown>): Promise<void> => {
            seen.push(`${what} ${String(await Promise.resolve(step).catch((error: Error) => error.name))}`);
          };
          await ctx
            .cancellationScope(async (outer) => {
              const step = outer.activity(work, 'x');
              step.ignore();
              await outer.sleep(1);
              outer.cancel('enough');
              await outer.cancellationScope(
                async (inner) => {
                  await note('step', step);
                  await note('inner', inner.activity(work, 'inner'));
                },
                { shieldParent },
              );
              await note('behind', outer.activity(work, 'behind'));
            })
            .catch(() => undefined);
          return seen.join(', ');
        });
        const delivered = new Set<string>();
        const stubs = stubRoutes();
        const routes: WorkflowTaskRoutes = {
          ...stubs,
          deliverScope: async (request) => {
            delivered.add(request.scope_id);
            return await (stubs.deliverScope as NonNullable<WorkflowTaskRoutes['deliverScope']>)(request);
          },
          openScope: async (request) => {
            assert.ok(!delivered.has(request.parent_scope_id), 'cancellation_scope_parent_delivery_prepared');
            return await (stubs.openScope as NonNullable<WorkflowTaskRoutes['openScope']>)(request);
          },
        };
        const finish = (h: History): void => {
          const open = h.events.filter(({ event_type: type, payload }) => type === 'ActivityScheduled' && !h.events.some((other) => other.event_type === 'ActivityCompleted' && other.payload['sequence'] === payload['sequence']));
          for (const { payload } of open) {
            h.complete(payload['sequence'] as number, 'done');
          }
        };
        const { results, history: recorded } = await drive(definition, [(h) => h.fire(3), finish, finish], options({ routes }), mode);
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), expected);
        assert.equal((await replay(definition, recorded.events)).outcome, 'completed');
      });
    }
  }
});
