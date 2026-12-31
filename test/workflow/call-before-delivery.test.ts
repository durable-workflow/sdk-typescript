// A checkpoint sends a service call that ends with its admission, while the
// run's cancellation still waits. The workflow then waits for that call. The
// call has ended, so the cancellation goes to the next wait.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineServiceOperation, defineWorkflow } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { drive, History } from './support.ts';

const calls = [
  ['taken', defineServiceOperation<[], string>('test', 'desk', 'open'), 'started'],
  ['refused', defineServiceOperation<[], string>('test', 'desk', 'missing'), 'ServiceOperationFailure'],
] as const;

describe("the run's cancellation behind a service call that a scope sends ahead", () => {
  for (const [which, operation, answer] of calls) {
    for (const mode of ['warm', 'cold'] as const) {
      test(`goes to the next wait when the call is ${which} (${mode})`, async () => {
        let seen: string[] = [];
        const definition = defineWorkflow('test.call-before-delivery', async (ctx) => {
          const order: string[] = (seen = []);
          await ctx.cancellationShield(() => ctx.sleep(1));
          const call = ctx.startServiceOperation(operation);
          call.ignore();
          order.push(await ctx.cancellationScope(async () => await call.then(({ status }) => status, (error: unknown) => (error as Error).name)));
          await ctx.sleep(600).catch((error: unknown) => order.push((error as Error).name));
          return order;
        });
        const history = new History({ whole: true });
        const cancel = (h: History): void => void h.requestRunCancellation('stop').fire(1);
        const { results } = await drive(definition, [cancel, () => undefined, () => undefined], undefined, mode, undefined, history);
        const last = results.at(-1);
        assert.equal(last?.outcome, 'completed', JSON.stringify(results));
        const delivered = results.flatMap(({ steps }) => steps).flatMap((sent) => (sent.kind === 'route' && sent.route === 'deliver-cancellation' ? [sent.call_kind] : []));
        assert.deepEqual([seen, delivered], [[answer, 'CancelledError'], ['timer']]);
        const live = seen;
        assert.equal((await replay(definition, history.events)).outcome, 'completed');
        assert.deepEqual(seen, live);
      });
    }
  }
});
