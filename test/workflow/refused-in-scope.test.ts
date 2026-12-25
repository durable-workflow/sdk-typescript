// Steps that can't run in a cancellation scope are refused before anything is
// sent. The refusal names the step, the scope and the place in the code, and
// says what to write instead. test/integration/refused-in-scope.integration.ts
// shows that a run goes on with what it says.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, defineActivity, defineServiceOperation, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, options } from './support.ts';

const work = defineActivity<[string], string>('work');
const refund = defineServiceOperation<[], string>('pay', 'cards', 'refund');
const go = defineSignal<[]>('go');
const kid = defineWorkflow('kid', async () => 'kid');
const outside = 'make the whole group outside the scope: call it on ctx, with members made with ctx';

const shapes: Record<string, { step: (scope: ScopeContext) => PromiseLike<unknown>; what: string; instead: string }> = {
  'a child workflow in ctx.all()': {
    step: (scope) => scope.all([scope.activity(work, '1'), scope.child(kid)]),
    what: "ctx.all() member 1 (child workflow kid) belongs to SCOPE, where a child workflow can't be in a group",
    instead: `Await the child by itself there: await scope.child(...). Or ${outside}`,
  },
  'a child workflow in ctx.allSettled()': {
    step: (scope) => scope.allSettled([scope.child(kid), scope.activity(work, '1')]),
    what: "ctx.allSettled() member 0 (child workflow kid) belongs to SCOPE, where a child workflow can't be in a group",
    instead: `Await the child by itself there: await scope.child(...). Or ${outside}`,
  },
  'a child workflow in ctx.race()': {
    step: (scope) => scope.race({ child: scope.child(kid), limit: scope.sleep(5) }),
    what: "ctx.race() member 0 (child workflow kid) belongs to SCOPE, where a child workflow can't be in a group",
    instead: `Await the child by itself there: await scope.child(...). Or ${outside}`,
  },
  'a local activity': {
    step: (scope) => scope.localActivity(work, '1'),
    what: "local activity work was called through SCOPE, where a local activity can't run",
    instead: 'Use an ordinary activity there: scope.activity(...), with the same reference. Or run the local activity outside the scope: ctx.localActivity(...)',
  },
  'a service operation': {
    step: (scope) => scope.serviceOperation(refund),
    what: "service operation pay/cards/refund was called through SCOPE, where a service operation can't run",
    instead: 'Call it outside the scope: ctx.serviceOperation(...)',
  },
  'a signal to another workflow': {
    step: (scope) => scope.signalExternalWorkflow('order-1', go),
    what: "signal go to workflow order-1 was sent through SCOPE, where a signal to another workflow can't be sent",
    instead: 'Send it outside the scope: ctx.signalExternalWorkflow(...)',
  },
};

const refusal = (result: ActivationResult | undefined): string => (result?.outcome === 'refused' ? result.refusal.message : JSON.stringify(result));

describe("a step that can't run in a cancellation scope", () => {
  for (const [name, { step, what, instead }] of Object.entries(shapes)) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`${name} is refused with the scope, the place and what to write instead, ${mode}`, async () => {
        const flow = defineWorkflow('test.refused', async (ctx: WorkflowContext) =>
          ctx.cancellationScope(async (scope) => {
            await scope.activity(work, 'before');
            scope.cancel('enough');
            await ctx.cancellationShield(async () => {
              await scope.activity(work, 'cleanup');
              await step(scope);
            });
          }));
        const { results, history } = await drive(flow, [(h) => h.complete(2, 'ok'), (h) => h.complete(4, 'ok')], options({ routes: { ...stubRoutes(), lateScopeDelivery: true } }), mode);
        const scope = String(history.events.find(({ event_type }) => event_type === 'CancellationScopeOpened')?.payload['scope_id']);
        const message = refusal(results.at(-1));
        assert.equal(message.replace(/ \(called at .*\/refused-in-scope\.test\.ts:\d+:\d+\)+/, ''), `${what.replace('SCOPE', `cancellation scope ${scope}`)}. ${instead}`);
        assert.match(message, /called at .*refused-in-scope\.test\.ts/);
        assert.deepEqual(results.at(-1)?.steps, []);
      });
    }
  }
});
