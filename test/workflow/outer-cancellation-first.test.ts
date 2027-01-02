// A scope has a step open, and a scope inside it awaits that step. One update
// cancels the inner scope, and the next one the outer scope, before anything is
// delivered. The outermost cancellation is the one that arrives at the step.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineUpdate, defineWorkflow, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.step');
const child = defineWorkflow('test.child', async () => 'child');
const cancel = defineUpdate<[string], null>('test.cancel');

const steps: Record<string, (scope: ScopeContext) => PromiseLike<unknown>> = {
  activity: (scope) => scope.activity(step, 'slow'),
  timer: (scope) => scope.sleep(600),
  child: (scope) => scope.child(child),
  condition: (scope) => scope.condition('never', () => false),
  group: (scope) => scope.all([scope.activity(step, 'slow'), scope.sleep(600)]),
  race: (scope) => scope.race({ work: scope.activity(step, 'slow'), limit: scope.sleep(600) }),
};

describe('Both scopes around a step are cancelled while it is open', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, start] of Object.entries(steps)) {
      for (const together of [false, true]) {
        test(`${name}, ${mode}, ${together ? 'in one task' : 'one task after the other'}: the outer cancellation arrives`, async () => {
          const definition = defineWorkflow('test.both', async (ctx: WorkflowContext) => {
            const scopes: Record<string, ScopeContext> = {};
            const seen: string[] = [];
            const note = (place: string) => (error: unknown): never => {
              seen.push(`${place}: ${error instanceof CancelledError ? error.scopeId === scopes['outer']?.scopeId ? 'outer' : 'inner' : String(error)}`);
              throw error;
            };
            ctx.setUpdateHandler(cancel, (which) => {
              scopes[which]?.cancel(which);
              return null;
            });
            await ctx
              .cancellationScope(async (outer) => {
                scopes['outer'] = outer;
                const open = start(outer);
                await outer
                  .cancellationScope(async (inner) => {
                    scopes['inner'] = inner;
                    await open;
                  })
                  .catch(note('inside'));
              })
              .catch(note('outside'))
              .catch(() => undefined);
            return seen;
          });
          const history = new History({ whole: true });
          const first = (h: History): unknown => h.update('test.cancel', ['inner']);
          const second = (h: History): unknown => h.update('test.cancel', ['outer']);
          const script = [...(together ? [(h: History) => (first(h), second(h))] : [first, second]), () => undefined, () => undefined];
          const { results } = await drive(definition, script, options(), mode, undefined, history).catch((error: unknown) => {
            throw new Error(`${String(error)}: ${history.events.map(({ event_type: type }) => type).join(' ')}`);
          });
          const last = results.find(({ outcome }) => outcome === 'completed');
          assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(results), ['inside: outer', 'outside: outer']);
          assert.equal(history.events.filter(({ event_type: type }) => type === 'CancellationScopeDeliveryPrepared').length, 1);
          assert.equal((await replay(definition, history.events)).outcome, 'completed');
        });
      }
    }
  }
});
