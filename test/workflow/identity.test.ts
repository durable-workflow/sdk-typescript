// Workflow identity (`ctx.workflowId`, `ctx.runId`) and the replay-aware
// logger: identity is the same on every replay, and the logger writes a
// record once, when the code that makes it first runs.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  type HistoryEvent,
  replay,
  WorkflowRun,
  type WorkflowLogSink,
} from '../../src/index.ts';
import { drive, History, options } from './support.ts';

const step = defineActivity<[string], string>('test.identity.step');
const go = defineSignal<[string]>('test.identity.go');
const seen = defineQuery<[], string>('test.identity.seen');
const poke = defineUpdate<[string], string>('test.identity.poke');

interface LogRecord {
  level: string;
  message: string;
  fields: Record<string, unknown>;
}

function sink(): WorkflowLogSink & { records: LogRecord[]; messages(): string[] } {
  const records: LogRecord[] = [];
  const write = (level: string) => (message: string, fields?: Record<string, unknown>) => {
    records.push({ level, message, fields: fields ?? {} });
  };
  return {
    records,
    messages: () => records.map((record) => record.message),
    debug: write('debug'),
    info: write('info'),
    warn: write('warn'),
    error: write('error'),
  };
}

const identified = defineWorkflow('test.identity.identified', async (ctx) => {
  ctx.logger.info('started', { step: 0 });
  const first = { workflowId: ctx.workflowId, runId: ctx.runId };
  const result = await ctx.activity(step, 'a');
  ctx.logger.warn('after activity', { result });
  await ctx.sleep(1);
  ctx.logger.debug('after timer');
  ctx.logger.error('finishing');
  return { first, last: { workflowId: ctx.workflowId, runId: ctx.runId }, result };
});

describe('workflow identity', () => {
  test('ctx.workflowId and ctx.runId come from the run options, the same on every task', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results } = await drive(identified, [(h) => h.complete(1, 'ok'), (h) => h.fire(2)], options({ workflowId: 'order-1', runId: 'run-1' }), mode);
      const last = results.at(-1);
      assert.equal(last?.outcome, 'completed', mode);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : null, {
        first: { workflowId: 'order-1', runId: 'run-1' },
        last: { workflowId: 'order-1', runId: 'run-1' },
        result: 'ok',
      });
    }
  });

  test('without options they come from the WorkflowStarted event, and are empty without it', async () => {
    const read = defineWorkflow('test.identity.read', async (ctx) => [ctx.workflowId, ctx.runId]);
    const started: HistoryEvent = { sequence: 1, event_type: 'WorkflowStarted', payload: { workflow_instance_id: 'order-2', workflow_run_id: 'run-2' } };
    const fromHistory = await replay(read, [started]);
    assert.deepEqual(fromHistory.outcome === 'completed' ? fromHistory.result : null, ['order-2', 'run-2']);
    const bare = await replay(read, [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    assert.deepEqual(bare.outcome === 'completed' ? bare.result : null, ['', '']);
    const overridden = await replay(read, [started], { workflowId: 'order-3', runId: 'run-3' });
    assert.deepEqual(overridden.outcome === 'completed' ? overridden.result : null, ['order-3', 'run-3']);
  });

  test('a query handler and an update validator read the same identity', async () => {
    const answering = defineWorkflow(
      'test.identity.answering',
      async (ctx) => {
        ctx.setQueryHandler(seen, () => `${ctx.workflowId}/${ctx.runId}`);
        ctx.setUpdateHandler(poke, (value: string) => value, {
          validator: (_value: string) => {
            if (ctx.runId !== 'run-4') {
              throw new Error('wrong run');
            }
          },
        });
        await ctx.waitForSignal(go);
      },
      { signals: [go], queries: [seen], updates: [poke], updateValidators: [poke] },
    );
    const run = new WorkflowRun(answering, options({ workflowId: 'order-4', runId: 'run-4' }));
    await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    assert.deepEqual(run.query(seen.name), { found: true, value: 'order-4/run-4' });
    assert.deepEqual(run.validateUpdate(poke.name, ['x']), { found: true });
    run.dispose();
  });
});

describe('the replay-aware logger', () => {
  test('writes each record once across warm and cold tasks, with the run identity', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const logs = sink();
      const { results } = await drive(
        identified,
        [(h) => h.complete(1, 'ok'), (h) => h.fire(2)],
        options({ workflowId: 'order-5', runId: 'run-5', logger: logs }),
        mode,
      );
      assert.equal(results.at(-1)?.outcome, 'completed');
      assert.deepEqual(
        logs.records.map((record) => [record.level, record.message]),
        [
          ['info', 'started'],
          ['warn', 'after activity'],
          ['debug', 'after timer'],
          ['error', 'finishing'],
        ],
        mode,
      );
      assert.deepEqual(logs.records[0]?.fields, { step: 0, workflowId: 'order-5', runId: 'run-5', workflowType: 'test.identity.identified' });
      assert.deepEqual(logs.records[1]?.fields, { result: 'ok', workflowId: 'order-5', runId: 'run-5', workflowType: 'test.identity.identified' });
    }
  });

  test('an offline replay of a finished history writes nothing', async () => {
    const { history } = await drive(identified, [(h) => h.complete(1, 'ok'), (h) => h.fire(2)]);
    const logs = sink();
    const replayed = await replay(identified, history.events, { logger: logs });
    assert.equal(replayed.outcome, 'completed');
    assert.deepEqual(logs.records, []);
  });

  test('a replay that reaches new code writes only the new records', async () => {
    const { history } = await drive(identified, [(h) => h.complete(1, 'ok')]);
    // The history ends at the timer this workflow is waiting on; firing it
    // runs the code after the timer for the first time.
    history.fire(2);
    const logs = sink();
    const replayed = await replay(identified, history.events, { logger: logs });
    assert.equal(replayed.outcome, 'completed');
    assert.deepEqual(logs.messages(), ['after timer', 'finishing']);
  });

  test("the task's signal is new even when the previous task's steps follow it in history", async () => {
    const handled = defineWorkflow(
      'test.identity.handled',
      async (ctx) => {
        const received: string[] = [];
        ctx.setSignalHandler(go, (value) => {
          ctx.logger.info('signal', { value });
          received.push(value);
        });
        ctx.logger.info('waiting');
        await ctx.condition('received', () => received.length > 0);
        ctx.logger.info('done');
        return received;
      },
      { signals: [go] },
    );
    const logs = sink();
    const history = new History();
    let run = new WorkflowRun(handled, options({ logger: logs }));
    const first = await run.activate(history.events);
    run.dispose();
    // The signal arrived while the first task ran, so Native recorded it
    // before the task's condition wait.
    const claim = history.signal(go.name, ['carol']);
    history.record(first.steps);
    run = new WorkflowRun(handled, options({ logger: logs }));
    const second = await run.activate(history.events, claim);
    run.dispose();
    assert.equal(second.outcome, 'completed', JSON.stringify(second));
    assert.deepEqual(logs.messages(), ['waiting', 'signal', 'done']);
  });

  test('a query, an update validator and code outside a task write nothing', async () => {
    const chatty = defineWorkflow(
      'test.identity.chatty',
      async (ctx) => {
        ctx.setQueryHandler(seen, () => {
          ctx.logger.info('query');
          return 'seen';
        });
        ctx.setUpdateHandler(poke, (value: string) => value, {
          validator: (_value: string) => {
            ctx.logger.info('validator');
          },
        });
        await ctx.waitForSignal(go);
      },
      { signals: [go], queries: [seen], updates: [poke], updateValidators: [poke] },
    );
    const logs = sink();
    const run = new WorkflowRun(chatty, options({ logger: logs }));
    await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    assert.deepEqual(run.query(seen.name), { found: true, value: 'seen' });
    assert.deepEqual(run.validateUpdate(poke.name, ['x']), { found: true });
    run.dispose();
    assert.deepEqual(logs.records, []);
  });

  test('a throwing or partial sink cannot fail the task', async () => {
    const throwing: WorkflowLogSink = {
      info() {
        throw new Error('sink is down');
      },
    };
    for (const logger of [throwing, {}]) {
      const { results } = await drive(identified, [(h) => h.complete(1, 'ok'), (h) => h.fire(2)], options({ logger }));
      assert.equal(results.at(-1)?.outcome, 'completed');
    }
  });

  test('without a sink the logger is silent and sends nothing', async () => {
    const plain = await drive(identified, [(h) => h.complete(1, 'ok'), (h) => h.fire(2)]);
    const logged = await drive(identified, [(h) => h.complete(1, 'ok'), (h) => h.fire(2)], options({ logger: sink() }));
    assert.deepEqual(
      logged.results.map((result) => result.steps),
      plain.results.map((result) => result.steps),
    );
  });
});
