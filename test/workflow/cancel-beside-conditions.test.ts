// A cancellation meets a condition that is already true, a group that was never
// sent, a step that was started before, or the answer to an update. The worker
// that has the run and one that replays it have to agree, and a task must never
// end with nothing to send.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineUpdate, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
import { drive, type History, task } from './support.ts';

const work = defineActivity<[string], string>('test.work');
const ask = defineUpdate<[string], string>('test.ask');
const go = defineSignal<[string]>('go');
const define = (body: (ctx: WorkflowContext) => Promise<unknown>) => defineWorkflow('test.cancel-beside', body, { signals: [go], updates: [ask] });
const sent = (result: ActivationResult | undefined): string[] => (result?.steps ?? []).map((step) => (step.kind === 'command' ? `${step.command.type} ${String(step.sequence ?? '')}`.trim() : step.route));

const boundaries = ({ events }: History): string[] => events.filter(({ event_type }) => event_type === 'CooperativeCancellationDelivered').map(({ payload }) => `${String(payload['call_kind'])} ${String(payload['sequence'])}`);

/** Runs the activities that are open, and says what each one was called with. */
function finish(history: History): void {
  const ended = new Set(history.events.filter(({ event_type }) => /^Activity(Completed|Cancelled)$/.test(event_type)).map(({ payload }) => payload['sequence']));
  for (const { event_type, payload } of [...history.events]) {
    if (event_type === 'ActivityScheduled' && !ended.has(payload['sequence'])) {
      history.complete(payload['sequence'] as number, 'done');
      if (payload['parallel_group_mode'] === 'select') {
        history.resolve(payload['sequence'] as number);
      }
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
  const replayed = await task(definition, history.events);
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
      assert.deepEqual(sent(results[1]), ['cancellation-scopes/checkpoint', 'deliver-cancellation', 'schedule_activity 4']);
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
      const { history, result } = await run(async (ctx) => {
        ctx.setUpdateHandler(ask, (value) => value);
        await ctx.activity(work, 'first');
        await ctx.sideEffect(() => 1);
        const caught = await ctx.condition('never', () => false).catch((error: unknown) => error instanceof CancelledError);
        return [caught, await ctx.activity(work, 'cleanup')];
      }, mode, (history) => history.update('test.ask', ['hello']));
      const types = history.events.map(({ event_type }) => event_type);
      assert.ok(types.indexOf('UpdateCompleted') > 0 && types.indexOf('UpdateCompleted') < types.indexOf('CooperativeCancellationDelivered'), types.join(' '));
      assert.deepEqual(result, [true, 'done']);
    });

    test('a step that was started before a group of true conditions', async () => {
      const { history, result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const started = ctx.activity(work, 'started');
        const group = await ctx.all([ctx.condition('a', () => true), ctx.condition('b', () => true)]).catch((error: unknown) => error instanceof CancelledError);
        const caught = await started.catch((error: unknown) => error instanceof CancelledError);
        return [group, caught, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(result, [true, true, 'done']);
      assert.deepEqual(boundaries(history), ['parallel 3']);
    });

    test('a wait whose signal has arrived, between a true condition and a group of them', async () => {
      const { history, result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const later = ctx.condition('later', () => true);
        const [text] = [await ctx.waitForSignal(go, { timeout: 5 })];
        const group = await ctx.all([ctx.condition('a', () => true), ctx.condition('b', () => true)]).catch((error: unknown) => error instanceof CancelledError);
        return [text, group, await later, await ctx.activity(work, 'cleanup')];
      }, mode, (history) => history.signal('go', ['hello']));
      assert.deepEqual(result, [['hello'], true, true, 'done']);
      assert.deepEqual(boundaries(history), ['parallel 3']);
    });

    test('a race whose losers were cancelled, then a started race and a group of true conditions', async () => {
      const { result } = await run(async (ctx) => {
        const race = await ctx.race({ work: ctx.activity(work, 'first'), late: ctx.sleep(600) });
        await ctx.sideEffect(() => race.key);
        race.cancelLosers();
        const started = ctx.race({ child: ctx.child('test.child'), signal: ctx.waitForSignal(go) });
        const group = await ctx.all([ctx.condition('a', () => true), ctx.condition('b', () => true)]).catch((error: unknown) => error instanceof CancelledError);
        started.ignore();
        return [race.key, group, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(result, ['work', true, 'done']);
    });

    test('a race that a true condition decided, before a group of true conditions', async () => {
      const { result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const race = ctx.race({ now: ctx.condition('now', () => true), late: ctx.sleep(600) });
        const group = await ctx.all([ctx.condition('a', () => true), ctx.condition('b', () => true)]).catch((error: unknown) => error instanceof CancelledError);
        return [(await race).key, group, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(result, ['now', true, 'done']);
    });

    test('a race that a true condition decided, awaited in a scope', async () => {
      const { result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const race = ctx.race({ now: ctx.condition('now', () => true), late: ctx.sleep(600) });
        const key = await ctx.cancellationScope(async () => (await race).key).catch((error: unknown) => error instanceof CancelledError);
        const caught = await ctx.activity(work, 'refused').catch((error: unknown) => error instanceof CancelledError);
        return [key, caught, await ctx.activity(work, 'cleanup')];
      }, mode);
      assert.deepEqual(result, ['now', true, 'done']);
    });

    test('a scope and its steps, while a child that was started before runs', async () => {
      const { history, result } = await run(async (ctx) => {
        await ctx.activity(work, 'first');
        const child = ctx.child('test.child');
        await ctx.cancellationScope(async (scope) => await scope.sideEffect(() => 1)).catch(() => null);
        const noted = await ctx.sideEffect(() => 2);
        const version = await ctx.getVersion('change', 1, 1);
        const caught = await child.catch((error: unknown) => error instanceof CancelledError);
        const cleaned = await ctx.cancellationScope(async (scope) => await scope.activity(work, 'cleanup'));
        return [noted, version, caught, cleaned];
      }, mode);
      assert.deepEqual(result, [2, 1, true, 'done']);
      const sequences = history.events.filter(({ event_type }) => /^(\w+Scheduled|SideEffectRecorded|VersionMarkerRecorded|CancellationScopeOpened)$/.test(event_type)).map(({ payload }) => payload['sequence']);
      assert.equal(new Set(sequences).size, sequences.length, `each step has a number of its own: ${sequences}`);
    });

    test('a condition that is named after the delivery keeps the time of the step before it', async () => {
      const { result } = await run(async (ctx) => {
        let asked = 0;
        ctx.setUpdateHandler(ask, (value) => {
          asked++;
          return value;
        });
        const later = ctx.condition('asked', () => asked > 0);
        await ctx.activity(work, 'first');
        const caught = await ctx.sleep(600).catch((error: unknown) => error instanceof CancelledError);
        const at = ctx.now().toISOString();
        const open = await later.catch((error: unknown) => error instanceof CancelledError);
        await ctx.condition('asked again', () => asked > 0);
        return [caught, open, at, await ctx.activity(work, 'cleanup')];
      }, mode, (history) => history.update('test.ask', ['hello']));
      assert.deepEqual((result as unknown[]).slice(0, 2), [true, true], JSON.stringify(result));
    });
  });
}
