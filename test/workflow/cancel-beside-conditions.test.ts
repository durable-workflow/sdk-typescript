// A cancellation meets a condition that is already true, a group that was never
// sent, or the answer to an update. The worker that has the run and one that
// replays it have to agree, and a task must never end with nothing to send.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineUpdate, defineWorkflow, type WorkflowContext, WorkflowRun } from '../../src/index.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const ask = defineUpdate<[string], string>('test.ask');
const define = (body: (ctx: WorkflowContext) => Promise<unknown>) => defineWorkflow('test.cancel-beside', body, { updates: [ask] });
const sent = (result: ActivationResult | undefined): string[] => (result?.steps ?? []).map((step) => (step.kind === 'command' ? `${step.command.type} ${String(step.sequence ?? '')}`.trim() : step.route));

/** Runs the activities that are open, and says what each one was called with. */
function finish(history: History): void {
  const ended = new Set(history.events.filter(({ event_type }) => /^Activity(Completed|Cancelled)$/.test(event_type)).map(({ payload }) => payload['sequence']));
  for (const { event_type, payload } of [...history.events]) {
    if (event_type === 'ActivityScheduled' && !ended.has(payload['sequence'])) {
      history.complete(payload['sequence'] as number, 'done');
    }
  }
}

/** Drives the workflow to its end; the run is cancelled when its first activity has ended. */
async function run(body: (ctx: WorkflowContext) => Promise<unknown>, mode: 'warm' | 'cold', first: (history: History) => void = () => undefined) {
  const definition = define(body);
  const start = (history: History): void => {
    finish(history);
    history.requestRunCancellation('stop');
    first(history);
  };
  const script = [start];
  let { results, history } = await drive(definition, script, undefined, mode);
  while (results.at(-1)?.outcome === 'open' && script.length < 7) {
    script.push(finish);
    ({ results, history } = await drive(definition, script, undefined, mode));
  }
  const last = results.at(-1);
  // History after the request, as another worker reads it at the end.
  const again = new WorkflowRun(definition, options());
  const replayed = await again.activate(history.events);
  again.dispose();
  assert.deepEqual([replayed.outcome, replayed.outcome === 'completed' ? replayed.result : replayed], [last?.outcome, last?.outcome === 'completed' ? last.result : last]);
  return { results, history, result: last?.outcome === 'completed' ? last.result : JSON.stringify(last) };
}

for (const mode of ['warm', 'cold'] as const) {
  describe(`A cancellation beside a condition that is already true, ${mode}`, () => {
    test('a step that was started before the condition is sent with it', async () => {
      const { results, result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const started = ctx.activity(work, 'started');
        await ctx.condition('true', () => true);
        const caught = await started.catch((error: unknown) => error instanceof CancelledError);
        return [caught, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(sent(results[1]), ['schedule_activity 2', 'open_condition_wait 3', 'resolve_condition_wait']);
      assert.deepEqual(result, [true, 'done']);
    });

    test('a group with such a condition is replaced as a whole, and the cleanup has the next numbers', async () => {
      for (const order of [[true, false], [false, true]]) {
        const { history, result } = await run(async (ctx) => {
          await ctx.activity(work, 'first');
          try {
            await ctx.all(order.map((holds, index) => ctx.condition(`group ${index}`, () => holds)));
          } catch (error) {
            assert.ok(error instanceof CancelledError);
          }
          return await ctx.all([ctx.activity(work, 'cleanup'), ctx.condition('cleanup', () => true)]);
        }, mode);
        assert.deepEqual(result, ['done', true]);
        assert.deepEqual(
          history.events.filter(({ event_type }) => /^(CooperativeCancellationDelivered|ActivityScheduled|ConditionWaitOpened)$/.test(event_type)).map(({ payload }) => payload['sequence']),
          [1, 2, 3, 4],
        );
      }
    });

    test('a step in another branch goes on behind the wait that was replaced', async () => {
      const { result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const versions: number[] = [];
        const other = async (): Promise<void> => {
          versions.push(await ctx.getVersion('other', 1, 1));
        };
        const [wait] = await Promise.allSettled([ctx.condition('never', () => false), other()]);
        return [wait.status, versions, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(result, ['rejected', [1], 'done']);
    });

    test('the task that got an update answers it', async () => {
      const { results, result } = await run(async (ctx) => {
        ctx.setUpdateHandler(ask, (value) => value);
        await ctx.activity(work, 'first');
        await ctx.sideEffect(() => 1);
        const caught = await ctx.condition('never', () => false).catch((error: unknown) => error instanceof CancelledError);
        return [caught, await ctx.activity(work, 'cleanup')];
      }, mode, (history) => history.update('test.ask', ['hello']));
      assert.ok(results.slice(0, 2).some((task) => sent(task).includes('complete_update')), JSON.stringify(results.map(sent)));
      assert.deepEqual(result, [true, 'done']);
    });
  });
}
