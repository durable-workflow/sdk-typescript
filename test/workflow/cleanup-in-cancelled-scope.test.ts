// A scope with `shieldParent` opens also after the cancellation of the scope
// around it has arrived. It got that cancellation again, so a cleanup in it
// never ran.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');

describe('a cleanup in a scope whose cancellation has arrived', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, shieldParent, expected] of [
      ['runs with shieldParent', true, 'cleanup done, after done'],
      ['is cancelled without it', false, 'cleanup CancelledError, after done'],
    ] as const) {
      test(`${name} (${mode})`, async () => {
        const definition = defineWorkflow('test.late-cleanup', async (ctx) => {
          const seen: string[] = [];
          const note = async (what: string, step: PromiseLike<unknown>): Promise<void> => {
            seen.push(`${what} ${String(await Promise.resolve(step).catch((error: Error) => error.name))}`);
          };
          await ctx
            .cancellationScope((outer) =>
              outer.cancellationScope(async (scope) => {
                scope.cancel('stop');
                try {
                  await scope.sleep(600);
                } catch (error) {
                  await note('cleanup', scope.cancellationScope((shield) => shield.activity(work, 'cleanup'), { shieldParent }));
                  throw error;
                }
              }),
            )
            .catch(() => undefined);
          await note('after', ctx.activity(work, 'after'));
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
        const { results, history: recorded } = await drive(definition, [() => undefined, finish, ...(shieldParent ? [finish] : [])], options({ routes }), mode);
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), expected);
        assert.equal((await replay(definition, recorded.events)).outcome, 'completed');
      });
    }
  }
});
