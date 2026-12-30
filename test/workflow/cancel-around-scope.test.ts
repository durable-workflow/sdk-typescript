// The run is cancelled while the workflow waits in a cancellation scope, and
// the cleanup is outside the scope, without a shield. Its own cancellation
// arrives where the scope's error leaves the outermost scope.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, type HistoryEvent, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { replay, WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { child, clean, flow, forms, slow } from './around-scope.ts';
import { drive, History, options } from './support.ts';

describe('a cleanup around a scope, in the test environment', () => {
  for (const [name, form] of Object.entries(forms)) {
    test(name, async () => {
      const env = new WorkflowTestEnvironment({ workflows: [flow, child] as never });
      const cleaned: string[] = [];
      env.mockActivity(clean, (_ctx, what) => {
        cleaned.push(what);
        return what;
      });
      env.mockActivity(slow, () => 'never', { takesSeconds: 600 });
      const handle = await env.start(flow, { args: [name] });
      const reached = (): boolean => handle.history().some(({ event_type }) => event_type === form.after);
      if (!reached()) {
        await env.sleep(1);
      }
      assert.ok(reached());
      await handle.cancel('stop');
      const end = await handle.result().catch((error: unknown) => error as { closedReason?: string });
      const history = handle.history();
      assert.equal((end as { closedReason?: string } | undefined)?.closedReason, form.closed ?? 'cancelled', String(end));
      assert.deepEqual(cleaned, form.cleaned);
      assert.deepEqual(history.filter(({ event_type }) => event_type === 'CooperativeCancellationDelivered').map(({ payload }) => payload['call_kind']), [form.delivered]);
      const replayed = await replay(flow, history);
      assert.ok(['completed', 'failed'].includes(replayed.outcome), JSON.stringify(replayed));
    });
  }
});

const step = defineActivity<[string], string>('around.step');

/** The run's request, which reaches the open scope. */
const cancelRun = (h: History): void => {
  h.requestRunCancellation('stop');
  h.propagateScopeRequest('scope-1', 'root');
};

const scoped = defineWorkflow('around.scoped', async (ctx) => {
  await ctx.cancellationScope((scope) =>
    scope.sleep(600).catch((error: unknown) => {
      ctx.sideEffect(() => 'noted');
      throw error;
    }),
  ).catch(() => undefined);
  return await ctx.activity(step, 'cleanup');
});

describe('the delivery where an error leaves the outermost scope', () => {
  test('takes the next sequence behind the steps before it, which are sent first', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const calls: unknown[] = [];
      const routes: WorkflowTaskRoutes = {
        ...stubRoutes(),
        checkpoint: ({ start_sequence, commands }) => void calls.push(['checkpoint', start_sequence, commands.map(({ type }) => type)]),
        deliverRunCancellation: (request) => {
          calls.push(['deliver', request.call_kind, request.sequence]);
          return { delivered: true };
        },
      };
      const { results, history } = await drive(scoped, [cancelRun, (h) => h.complete(5, 'cleaned')], options({ routes }), mode);
      assert.deepEqual(calls, [['checkpoint', 3, ['record_side_effect']], ['deliver', 'cancellation_scope', 4]]);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
      assert.equal((await replay(scoped, history.events)).outcome, 'completed');
    }
  });

  test('isn’t made again when a new worker replays it, and is asked for if the task before was lost in front of it', async () => {
    const { history } = await drive(scoped, [cancelRun], options());
    const at = history.events.findIndex(({ event_type }) => event_type === 'CooperativeCancellationDelivered');
    for (const [length, asks] of [[at, 1], [at + 1, 0], [history.events.length, 0]] as const) {
      let asked = 0;
      const run = new WorkflowRun(scoped, options({ routes: { ...stubRoutes(), deliverRunCancellation: () => (asked++, { delivered: true }) } }));
      const result = await run.activate(history.events.slice(0, length));
      run.dispose();
      assert.deepEqual([asked, result.outcome], [asks, 'open'], `${String(length)} events: ${JSON.stringify(result)}`);
    }
  });

  test('an outcome that came while the task delivered is seen after it', async () => {
    const definition = defineWorkflow('around.beside', async (ctx) => {
      const beside = ctx.activity(step, 'beside');
      beside.ignore();
      const seen: string[] = [];
      await ctx.cancellationScope((scope) => scope.sleep(600)).catch(() => undefined);
      seen.push(await ctx.activity(step, 'cleanup'));
      seen.push(await beside);
      return seen;
    });
    for (const mode of ['warm', 'cold'] as const) {
      const run = await drive(definition, [cancelRun, (h) => h.complete(5, 'cleanup')], options(), mode);
      const events = run.history.events;
      const at = events.findIndex(({ event_type }) => event_type === 'CooperativeCancellationDelivered');
      const outcome: HistoryEvent = { event_type: 'ActivityCompleted', sequence: 0, payload: { sequence: 1, activity_type: 'around.step', result: 'beside' } } as unknown as HistoryEvent;
      const mixed = [...events.slice(0, at), outcome, ...events.slice(at)].map((event, index) => ({ ...event, sequence: index + 1 }));
      const replayed = await replay(definition, mixed);
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
    }
  });

  test('a query sees the workflow in front of the exit until the delivery is recorded', async () => {
    const { history } = await drive(scoped, [cancelRun], options());
    const at = history.events.findIndex(({ event_type }) => event_type === 'CooperativeCancellationDelivered');
    const run = new WorkflowRun(scoped, {});
    const result = await run.activate(history.events.slice(0, at));
    run.dispose();
    assert.deepEqual([result.outcome, result.steps.some((sent) => sent.kind === 'command' && sent.command.type === 'schedule_activity')], ['open', false]);
  });

  test('history that has a step or another delivery there is nondeterministic', async () => {
    const { history } = await drive(scoped, [cancelRun], options());
    const events = history.events;
    const at = events.findIndex(({ event_type }) => event_type === 'CooperativeCancellationDelivered');
    const numbered = (list: readonly HistoryEvent[]): HistoryEvent[] => list.map((event, index) => ({ ...event, sequence: index + 1 }));
    const without = numbered(events.filter((_, index) => index !== at)).map((event) => (event.event_type === 'ActivityScheduled' ? { ...event, payload: { ...event.payload, sequence: 4 } } : event));
    const elsewhere = numbered(events).map((event, index) => (index === at ? { ...event, payload: { ...event.payload, call_kind: 'activity' } } : event));
    for (const recorded of [without, elsewhere]) {
      const run = new WorkflowRun(scoped, options());
      const result = await run.activate(recorded);
      run.dispose();
      assert.equal(result.outcome, 'nondeterminism', JSON.stringify(result));
    }
  });

  test('a signal to another workflow goes first, and the same task delivers', async () => {
    const definition = defineWorkflow('around.signal', async (ctx) => {
      await ctx.cancellationScope((scope) =>
        scope.sleep(600).catch((error: unknown) => {
          ctx.signalExternalWorkflow('other', 'told').ignore();
          throw error;
        }),
      ).catch(() => undefined);
      return await ctx.activity(step, 'cleanup');
    });
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(definition, [cancelRun, (h) => h.complete(5, 'cleaned')], options(), mode);
      assert.deepEqual(results[1]?.steps.map((sent) => (sent.kind === 'route' ? sent.route : sent.command.type)), ['cancellation-scopes/deliver', 'cancellation-scopes/checkpoint', 'deliver-cancellation', 'schedule_activity']);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
      assert.equal((await replay(definition, history.events)).outcome, 'completed');
    }
  });
});
