// A cancelled scope waits for its child to stop, and updates arrive. The Server
// takes only answers then, so an update whose handler does more stays open.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineUpdate, defineWorkflow, type ScopeContext, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const child = defineWorkflow('test.child', async () => 'child');
const cancel = defineUpdate<[], number>('cancel');
const count = defineUpdate<[], number>('count');
const near = defineUpdate<[], number>('near');
const nearby = defineActivity<[], string>('test.nearby');
const late = defineUpdate<[], number>('late');
const bump = defineSignal<[]>('bump');

const flow = defineWorkflow(
  'test.stopping',
  async (ctx) => {
    let calls = 0;
    const scopes: ScopeContext[] = [];
    ctx.setSignalHandler(bump, () => {
      calls += 10;
    });
    ctx.setUpdateHandler(count, () => ++calls);
    ctx.setUpdateHandler(near, () => {
      ctx.localActivity(nearby).ignore();
      return ++calls;
    });
    ctx.setUpdateHandler(cancel, () => {
      scopes[0]?.cancel('outer');
      return ++calls;
    });
    await ctx
      .cancellationScope(async (outer) => {
        scopes.push(outer);
        await outer
          .cancellationScope(async (inner) => {
            void inner.child(child, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
            await inner.sleep(1);
            inner.cancel('inner');
            await inner.sleep(600);
          })
          .catch(() => undefined);
        ctx.setUpdateHandler(late, () => ++calls);
        await outer.sleep(600);
      })
      .catch(() => undefined);
    return calls;
  },
  { signals: [bump], updates: [cancel, count, near, late] },
);

describe('updates while a scope waits for its child to stop', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, arrive, answered, calls] of [
      ['an answer goes out at once', ['count'], ['count'], 1],
      ['one that cancels a scope stays open', ['cancel'], [], 1],
      ['one behind it is still answered', ['cancel', 'count'], ['count'], 2],
      ['one in front of it too', ['count', 'cancel'], ['count'], 2],
      ['one without a handler stays open, and what is behind it', ['late', 'count'], [], 2],
      ['one that starts a local activity stays open, and the activity runs once, after the delivery', ['near'], [], 1],
      ['one behind that is still answered', ['near', 'count'], ['count'], 2],
      ['a signal in front counts', ['bump', 'count'], ['count'], 11],
    ] as Array<[string, string[], string[], number]>) {
      test(`${name}, ${mode}`, async () => {
        const history = new History({ whole: true });
        let waits = true;
        let asked: Parameters<NonNullable<WorkflowTaskRoutes['deliverScope']>>[0] | null = null;
        const prepared = (h: History): void => {
          if (asked !== null) {
            h.prepareDelivery(asked.scope_id, asked);
          }
          asked = null;
        };
        const ran: string[] = [];
        let delivered = false;
        const routes: WorkflowTaskRoutes = {
          ...stubRoutes(),
          runLocalActivity: async () => {
            ran.push(delivered ? 'after the delivery' : 'before it');
            return { outcome: 'completed', result: 'near', attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }] };
          },
          deliverScope: (request) => {
            asked = waits ? request : null;
            if (!waits) {
              history.meanwhile = (h) => h.deliverPrepared(request.scope_id);
            }
            delivered = !waits;
            return { delivered };
          },
        };
        const names = new Map<string, string>();
        const completed = (): Array<string | undefined> => history.events.filter(({ event_type: type }) => type === 'UpdateCompleted').map(({ payload }) => names.get(String(payload['update_id'])));
        let early: unknown;
        const { results } = await drive(
          flow,
          [
            (h) => h.fire(4),
            () => undefined, // this task asks for the delivery
            (h) => {
              prepared(h);
              for (const each of arrive) {
                if (each === 'bump') {
                  h.signal('bump');
                } else {
                  names.set(h.update(each), each);
                }
              }
            },
            (h) => {
              early = completed();
              prepared(h);
              waits = false;
              h.add('ChildRunCancelled', { sequence: 3 });
            },
            ...(arrive.includes('cancel') ? [] : [(h: History): void => void names.set(h.update('cancel'), 'cancel')]),
            () => undefined, // and this one delivers the outer cancellation
          ],
          options({ routes }),
          mode,
          undefined,
          history,
        );
        assert.deepEqual(early, answered);
        assert.deepEqual(ran, arrive.includes('near') ? ['after the delivery'] : []);
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(results), arrive.includes('cancel') ? calls : calls + 1);
        assert.equal(completed().length, names.size);
        assert.equal((await replay(flow, history.events)).outcome, 'completed');
      });
    }
  }
});
