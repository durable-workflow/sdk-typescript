// A member of an `any` or an `allSettled` has failed, and the workflow still
// waits for the others when it is cancelled. Native refuses a delivery at the
// whole group then, so the engine names a member that is still open.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, type WorkflowContext, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step', { retryPolicy: { maxAttempts: 1 } });
const child = defineWorkflow('test.child', async () => 'child');

type Asked = Parameters<NonNullable<WorkflowTaskRoutes['deliverRunCancellation']>>[0];

const waits: Record<string, { wait: (ctx: WorkflowContext) => PromiseLike<unknown>; whole: [string, number]; open: [string, number] }> = {
  allSettled: { wait: (ctx) => ctx.allSettled([ctx.activity(step, 'fails'), ctx.activity(step, 'a'), ctx.sleep(600)]), whole: ['parallel', 1], open: ['activity', 2] },
  any: { wait: (ctx) => ctx.any({ failed: ctx.activity(step, 'fails'), open: ctx.sleep(600) }), whole: ['selection_handle', 3], open: ['timer', 2] },
  'any with a group': { wait: (ctx) => ctx.any({ open: ctx.condition('never', () => false), failed: ctx.all([ctx.child(child), ctx.child(child)]) }), whole: ['selection_handle', 4], open: ['condition', 1] },
};

describe('a run cancelled after a member has failed', () => {
  for (const [name, { wait, whole, open }] of Object.entries(waits)) {
    for (const mode of ['warm', 'cold'] as const) {
      for (const failure of ['before', 'after'] as const) {
        test(`${name}, the failure ${failure} the request, ${mode}`, async () => {
          const definition = defineWorkflow('test.after-failure', async (ctx) => {
            await wait(ctx);
          });
          const asked: Asked[] = [];
          const routes: WorkflowTaskRoutes = {
            ...stubRoutes(),
            deliverRunCancellation: (request) => {
              asked.push(request);
              return { delivered: true };
            },
          };
          const fails = (h: History): void => {
            if (name === 'any with a group') {
              h.add('ChildRunFailed', { sequence: 2, message: 'no' });
            } else {
              h.fail(1, 'no');
            }
          };
          const { results, history } = await drive(definition, failure === 'before' ? [fails, (h) => h.requestRunCancellation('stop')] : [(h) => h.requestRunCancellation('stop')], options({ routes }), mode);
          assert.equal(results.at(-1)?.outcome, 'failed', JSON.stringify(results));
          assert.deepEqual(asked.map(({ call_kind, sequence }) => [call_kind, sequence]), [failure === 'before' ? open : whole]);
          assert.equal((await replay(definition, history.events)).outcome, 'failed');
          if (failure === 'after') {
            // The member fails while the task delivers, which can't know of it: history has the failure first.
            const failed = await drive(definition, [fails], options({ routes }));
            const type = name === 'any with a group' ? 'ChildRunFailed' : 'ActivityFailed';
            const event = failed.history.events.find(({ event_type: other }) => other === type) as (typeof history.events)[number];
            const at = history.events.findIndex(({ event_type: other }) => other === 'CooperativeCancellationRequested') + 1;
            const events = [...history.events.slice(0, at), event, ...history.events.slice(at)].map((entry, index) => ({ ...entry, sequence: index + 1 }));
            const replayed = await replay(definition, events);
            assert.equal(replayed.outcome, 'failed', JSON.stringify(replayed));
          }
        });
      }
    }
  }
});
