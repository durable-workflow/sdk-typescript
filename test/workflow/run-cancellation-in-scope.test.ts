// A run is cancelled while the workflow waits in a cancellation scope. The
// scope's cancellation is delivered first, then the run's own where the scope's
// error leaves the outermost scope, all in one task: Native may not offer another.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { CancelledError, defineActivity, defineSignal, defineWorkflow, type ScopeContext, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[], string>('test.step');
const cleanup = defineActivity<[], string>('test.cleanup');
const go = defineSignal<[]>('test.go');
const child = defineWorkflow('test.child', async () => 'child');

/** Each wait, its boundary once it was sent, and its boundary when a delivery takes its place. */
const waits: Record<string, { run: (scope: ScopeContext) => PromiseLike<unknown>; sent: string; unsent: string; span: number }> = {
  activity: { run: (scope) => scope.activity(step), sent: 'activity', unsent: 'activity', span: 1 },
  timer: { run: (scope) => scope.sleep(600), sent: 'timer', unsent: 'timer', span: 1 },
  child: { run: (scope) => scope.child(child), sent: 'child', unsent: 'child', span: 1 },
  signal: { run: (scope) => scope.waitForSignal(go), sent: 'signal', unsent: 'signal', span: 1 },
  condition: { run: (scope) => scope.condition('never', () => false), sent: 'condition', unsent: 'condition', span: 1 },
  group: { run: (scope) => scope.all([scope.sleep(600), scope.sleep(601), scope.sleep(602)]), sent: 'parallel', unsent: 'parallel', span: 3 },
  selection: { run: (scope) => scope.race({ work: scope.activity(step), timeout: scope.sleep(600) }), sent: 'selection_handle', unsent: 'parallel', span: 2 },
};

interface Shape {
  /** Scopes around the wait. */
  depth?: number;
  /** A step in the task that begins the wait. */
  before?: (ctx: WorkflowContext) => unknown;
  cleanUp?: 'plain' | 'saga';
}

/** Records which cancellations the workflow saw. The cleanup is an ordinary step. */
function workflow(run: (scope: ScopeContext) => PromiseLike<unknown>, seen: string[], { depth = 1, before, cleanUp = 'plain' }: Shape = {}) {
  return defineWorkflow(
    'test.run-cancellation-in-scope',
    async (ctx) => {
      seen.length = 0;
      const nested = (left: number): PromiseLike<unknown> => ctx.cancellationScope((scope) => (left === 1 ? work(scope) : nested(left - 1)));
      const work = async (scope: ScopeContext): Promise<unknown> => {
        before?.(ctx);
        return await run(scope);
      };
      const note = (error: unknown): void => {
        assert.ok(error instanceof CancelledError, String(error));
        assert.equal(error.cancellationCause, 'cancellation');
        seen.push(error.scopeId === 'root' ? 'root' : 'scope');
      };
      const saga = ctx.saga();
      saga.addCompensation(cleanup);
      try {
        await nested(depth);
      } catch (error) {
        note(error);
        if (cleanUp === 'saga') {
          await saga.compensate(error);
        } else {
          assert.equal(ctx.signal.aborted, true);
          await ctx.activity(cleanup);
        }
        return 'cleaned';
      }
      return 'finished';
    },
    { signals: [go] },
  );
}

const scopeIds = (history: History): string[] =>
  history.events.filter((event) => event.event_type === 'CancellationScopeOpened').map((event) => String(event.payload['scope_id']));

/** The run's request, which reaches every open scope. */
function cancelRun(history: History): void {
  history.requestRunCancellation('stop');
  for (const [index, id] of scopeIds(history).entries()) {
    history.propagateScopeRequest(id, index === 0 ? 'root' : (scopeIds(history)[index - 1] as string));
  }
}

// The Server leaves the span of a single step out of the run's delivery.
const deliveries = (history: History): unknown[] =>
  history.events
    .filter((event) => ['CancellationScopeDelivered', 'CooperativeCancellationDelivered'].includes(event.event_type))
    .map((event) => [event.event_type === 'CancellationScopeDelivered' ? 'scope' : 'root', event.payload['call_kind'], event.payload['sequence'], event.payload['sequence_span'] ?? 1]);

const cleanups = (history: History): unknown[] =>
  history.events.filter((event) => event.event_type === 'ActivityScheduled' && event.payload['activity_type'] === 'test.cleanup').map((event) => event.payload['sequence']);

/** Every prefix that a task can start from replays without a difference. */
async function replaysEverywhere(definition: ReturnType<typeof workflow>, history: History, from: number): Promise<void> {
  for (let length = from; length <= history.events.length; length++) {
    const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
    try {
      const result = await run.activate(history.events.slice(0, length));
      assert.ok(result.outcome === 'open' || result.outcome === 'completed', `after ${history.events[length - 1]?.event_type}: ${JSON.stringify(result)}`);
    } finally {
      run.dispose();
    }
  }
}

describe('A run cancelled while it waits in a cancellation scope', () => {
  for (const mode of ['warm', 'cold'] as const) {
    for (const [name, { run, sent, unsent, span }] of Object.entries(waits)) {
      for (const depth of [1, 2]) {
        test(`${name}, open, ${depth} deep, ${mode}: both cancellations arrive in one task, and the cleanup runs`, async () => {
          const seen: string[] = [];
          const definition = workflow(run, seen, { depth });
          const { results, history } = await drive(definition, [cancelRun, (h) => h.complete(cleanups(h)[0] as number, 'ok')], undefined, mode);
          assert.deepEqual(seen, ['scope']);
          const last = results.at(-1);
          assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
          const wait = depth + 1;
          // The delivery at a selection takes the next sequence, others the wait's own.
          const scopeAt = sent === 'selection_handle' ? wait + span : wait;
          const rootAt = wait + span + (sent === 'selection_handle' ? 1 : 0);
          assert.deepEqual(deliveries(history), [
            ['scope', sent, scopeAt, sent === 'parallel' ? span : 1],
            ['root', 'cancellation_scope', rootAt, 1],
          ]);
          assert.deepEqual(cleanups(history), [rootAt + 1]);
          await replaysEverywhere(definition, history, history.events.findIndex((event) => event.event_type === 'CancellationScopeRequested') + depth);
        });
      }

      test(`${name}, not sent yet, ${mode}: the scope's cancellation takes its place`, async () => {
        const seen: string[] = [];
        const definition = workflow(run, seen);
        const history = new History();
        history.record([{ kind: 'route', route: 'cancellation-scopes/open', sequence: 1, scope_id: 'scope-1', parent_scope_id: 'root', shield_parent: false }]);
        cancelRun(history);
        const requested = history.events.length;
        let workflowRun = new WorkflowRun(definition, options({ routes: stubRoutes() }));
        const first = await workflowRun.activate(history.events);
        assert.deepEqual(
          first.steps.map((sentStep) => (sentStep.kind === 'route' ? sentStep.route : sentStep.command.type)),
          ['cancellation-scopes/deliver', 'deliver-cancellation', 'schedule_activity'],
        );
        history.record(first.steps);
        assert.deepEqual(deliveries(history), [
          ['scope', unsent, 2, span],
          ['root', 'cancellation_scope', 2 + span, 1],
        ]);
        assert.deepEqual(cleanups(history), [3 + span]);
        history.complete(3 + span, 'ok');
        if (mode === 'cold') {
          workflowRun.dispose();
          workflowRun = new WorkflowRun(definition, options({ routes: stubRoutes() }));
        }
        const last = await workflowRun.activate(history.events);
        workflowRun.dispose();
        assert.equal(last.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
        assert.deepEqual(seen, ['scope']);
        await replaysEverywhere(definition, history, requested);
      });
    }

    test(`a saga compensates in the task that delivers the scope's cancellation, ${mode}`, async () => {
      const seen: string[] = [];
      const definition = workflow((scope) => scope.sleep(600), seen, { cleanUp: 'saga' });
      const { results, history } = await drive(definition, [cancelRun, (h) => h.complete(4, 'ok')], undefined, mode);
      const last = results.at(-1);
      assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
      assert.deepEqual(seen, ['scope']);
      assert.deepEqual(cleanups(history), [4]);
      await replaysEverywhere(definition, history, 5);
    });
  }

  test('steps before a wait that was never sent are sent first, and the same task delivers', async () => {
    const seen: string[] = [];
    let values = 0;
    const definition = workflow((scope) => scope.waitForSignal(go), seen, { before: (ctx) => void ctx.sideEffect(() => ++values) });
    const history = new History();
    history.record([{ kind: 'route', route: 'cancellation-scopes/open', sequence: 1, scope_id: 'scope-1', parent_scope_id: 'root', shield_parent: false }]);
    cancelRun(history);
    const attempt = async (): Promise<Awaited<ReturnType<WorkflowRun['activate']>>> => {
      const run = new WorkflowRun(definition, options({ routes: stubRoutes() }));
      try {
        return await run.activate(history.events);
      } finally {
        run.dispose();
      }
    };
    const first = await attempt();
    assert.deepEqual(
      first.steps.map((sentStep) => (sentStep.kind === 'route' ? sentStep.route : sentStep.command.type)),
      ['cancellation-scopes/checkpoint', 'cancellation-scopes/deliver', 'deliver-cancellation', 'schedule_activity'],
    );
    history.record(first.steps);
    assert.deepEqual(deliveries(history), [
      ['scope', 'signal', 3, 1],
      ['root', 'cancellation_scope', 4, 1],
    ]);
    history.complete(5, 'ok');
    const last = await attempt();
    assert.equal(last.outcome === 'completed' ? last.result : JSON.stringify(last), 'cleaned');
    assert.equal(values, 1);
  });
});
