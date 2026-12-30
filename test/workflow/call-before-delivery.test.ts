// A checkpoint sends a service call that ends with its admission, while the
// run's cancellation still waits. The workflow then waits for that call. The
// call has ended, so the cancellation goes to the next wait.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineServiceOperation, defineWorkflow, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { History, options } from './support.ts';

const open = defineServiceOperation<[], string>('test', 'desk', 'open');

describe("the run's cancellation behind a service call that a scope sends ahead", () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`goes to the next wait (${mode})`, async () => {
      let seen: string[] = [];
      const definition = defineWorkflow('test.call-before-delivery', async (ctx) => {
        const order: string[] = (seen = []);
        await ctx.cancellationShield(() => ctx.sleep(1));
        const call = ctx.startServiceOperation(open);
        call.ignore();
        order.push(await ctx.cancellationScope(async () => (await call).status));
        await ctx.sleep(600).catch((error: unknown) => order.push((error as Error).name));
        return order;
      });
      const history = new History({ whole: true });
      const delivered: unknown[] = [];
      const routes: WorkflowTaskRoutes = {
        ...stubRoutes(),
        openScope: (request) => {
          history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id: 'scope-1', ...request }]);
          return { scope_id: 'scope-1' };
        },
        checkpoint: ({ start_sequence, commands }) => {
          history.record([{ kind: 'route', route: 'cancellation-scopes/checkpoint', start_sequence, commands: commands.map((command, index) => ({ sequence: start_sequence + index, command })) }]);
        },
        deliverRunCancellation: ({ sequence, call_kind }) => {
          delivered.push(call_kind);
          history.record([{ kind: 'route', route: 'deliver-cancellation', sequence, call_kind }]);
          return { delivered: true };
        },
        recordedSince: (known) => history.events.slice(known),
      };
      let run = new WorkflowRun(definition, options());
      try {
        for (let task = 0; task < 5 && !run.closed; task++) {
          if (task === 1) {
            history.requestRunCancellation('stop');
            history.fire(1);
          }
          if (mode === 'cold') {
            run.dispose();
            run = new WorkflowRun(definition, options());
          }
          const result = await run.activate(history.events.slice(), history.handOut(), routes);
          assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
          history.record(result.steps.filter(({ kind }) => kind !== 'route'));
        }
        assert.ok(run.closed);
      } finally {
        run.dispose();
      }
      assert.deepEqual([seen, delivered], [['started', 'CancelledError'], ['timer']]);
      const live = seen;
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
      assert.deepEqual(seen, live);
    });
  }
});
