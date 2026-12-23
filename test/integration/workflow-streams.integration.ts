// Workflow streams: a run writes its output while it runs, and clients read it.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, implementActivity, ServerError, WorkflowFailedError, WorkflowStreamFailedError, type WorkflowStreamItem } from '../../src/index.ts';
import { client, eventTypes, history, skip, unique, withWorker } from './support.ts';

const step = defineActivity<[number], number>('it.streams.step');
const go = defineSignal<[]>('it.streams.go');
const activities = [implementActivity(step, async (_ctx, value) => value)];

const report = defineWorkflow(
  'it.streams.report',
  async (ctx, wait: boolean) => {
    ctx.appendWorkflowStream('progress', [{ payload: { percent: 0 }, itemType: 'percent' }, { payload: null }]);
    await ctx.activity(step, 1);
    ctx.appendWorkflowStream('progress', [{ payload: [1n, 'two', new Uint8Array([3])], contentType: 'application/x-list' }]);
    if (wait) {
      await ctx.waitForSignal(go);
    }
    await ctx.sleep(1);
    ctx.appendWorkflowStream('progress', [{ payload: 'last' }]);
    ctx.closeWorkflowStream('progress', { retentionSeconds: 600 });
    ctx.failWorkflowStream('log', 'disk full');
    return 'done';
  },
  { signals: [go] },
);

async function collect<Payload>(items: AsyncIterable<WorkflowStreamItem<Payload>>): Promise<WorkflowStreamItem<Payload>[]> {
  const all: WorkflowStreamItem<Payload>[] = [];
  for await (const item of items) {
    all.push(item);
  }
  return all;
}

const scoped = defineWorkflow('it.streams.scoped', async (ctx) => {
  ctx.appendWorkflowStream('scoped', [{ payload: 'before' }]);
  await ctx.cancellationScope(async (scope) => {
    ctx.appendWorkflowStream('scoped', [{ payload: 'inside' }]);
    return await scope.activity(step, 1);
  });
  ctx.appendWorkflowStream('scoped', [{ payload: 'after' }]);
});

const late = defineWorkflow('it.streams.late', async (ctx) => {
  ctx.closeWorkflowStream('late');
  await ctx.sleep(1);
  ctx.appendWorkflowStream('late', [{ payload: 1 }]);
});

const busy = defineWorkflow('it.streams.busy', async (ctx) => {
  const long = ctx.sleep(600);
  await ctx.sleep(1);
  ctx.appendWorkflowStream('progress', [{ payload: 'halfway' }]);
  await long;
});

const rounds = defineWorkflow('it.streams.rounds', async (ctx, round: number) => {
  ctx.appendWorkflowStream('log', Array.from({ length: 150 }, (_, index) => ({ payload: [round, index] })));
  await ctx.sleep(1);
  if (round < 3) {
    return ctx.continueAsNew([round + 1]);
  }
  return ctx.closeWorkflowStream('log');
});

const unfinished = defineWorkflow('it.streams.unfinished', async (ctx, how: string) => {
  ctx.appendWorkflowStream('log', [{ payload: how }]);
  await ctx.sleep(1);
  if (how === 'fail') {
    ctx.failWorkflowStream('log', 'overloaded');
  } else if (how === 'throw') {
    throw new Error('crash');
  }
});

describe('workflow streams', { skip }, () => {
  test('an item arrives while the workflow goes on waiting for something it started before', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    await withWorker({ taskQueue, workflows: [busy] }, async () => {
      const handle = await client().start(busy, { workflowId: taskQueue, taskQueue });
      const items = handle.workflowStream('progress').items()[Symbol.asyncIterator]();
      assert.equal((await items.next()).value?.payload, 'halfway');
      await items.return?.();
      assert.equal((await handle.describe()).status, 'waiting');
      await handle.terminate('seen');
    });
  });

  for (const stickyCacheSize of [100, 0]) {
    test(`each item is written once and read in order, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('streams');
      await withWorker({ taskQueue, workflows: [report], activities, stickyCacheSize }, async () => {
        const handle = await client().start(report, { workflowId: taskQueue, taskQueue, args: [false] });
        const stream = handle.workflowStream('progress');
        assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
        const items = await collect(stream.items());
        assert.deepEqual(items.map((item) => [item.offset, item.payload, item.itemType, item.contentType, item.origin]), [
          [0, { percent: 0 }, 'percent', null, 'workflow_command'],
          [1, null, null, null, 'workflow_command'],
          [2, [1, 'two', new Uint8Array([3])], null, 'application/x-list', 'workflow_command'],
          [3, 'last', null, null, 'workflow_command'],
        ]);
        assert.equal(new Set(items.map((item) => item.idempotencyKey)).size, 4);
        const streams = await handle.workflowStreams();
        assert.deepEqual(streams.map((each) => [each.name, each.status, each.lastOffset, each.errorReason, each.retentionSeconds]).sort(([left], [right]) => String(left).localeCompare(String(right))), [
          ['log', 'errored', -1, 'disk full', 3600],
          ['progress', 'closed', 3, null, 600],
        ]);
        const types = eventTypes(await history(handle.workflowId, handle.runId as string));
        assert.equal(types.filter((type) => type === 'SideEffectRecorded').length, 5);
        assert.ok(!types.includes('WorkflowTaskFailed'));
      });
    });
  }

  test('a reader waits for new items, and goes on where it stopped', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    await withWorker({ taskQueue, workflows: [report], activities }, async () => {
      const handle = await client().start(report, { workflowId: taskQueue, taskQueue, args: [true] });
      const stream = client().handle(handle.workflowId).workflowStream('progress');
      for (let offset = -1; offset < 2; offset = (await stream.describe().catch(() => ({ lastOffset: -1 }))).lastOffset) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      const first = await stream.read({ maxItems: 2 });
      assert.deepEqual([first.items.length, first.nextOffset, first.isLast, first.stream.status], [2, 2, false, 'open']);
      const rest = collect(stream.items({ from: first.nextOffset }));
      const waiting = stream.read({ from: 3, waitSeconds: 20 });
      const started = Date.now();
      await assert.rejects(stream.read({ from: 3, waitSeconds: 20, signal: AbortSignal.timeout(300) }));
      assert.ok(Date.now() - started < 5_000);
      await handle.signal(go);
      assert.deepEqual((await waiting).items.map((item) => item.payload), ['last']);
      assert.deepEqual((await rest).map((item) => item.offset), [2, 3]);
      assert.equal(await handle.result({ timeoutMs: 30_000 }), 'done');
    });
  });

  test('a reader that starts before the first item reads all of them, also when the run leaves the stream open', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    const slow = defineWorkflow('streams.slow', async (ctx, name: string, close: boolean) => {
      await ctx.sleep(2);
      if (name !== '') {
        ctx.appendWorkflowStream(name, [{ payload: 'one' }]);
        await ctx.sleep(1);
        ctx.appendWorkflowStream(name, [{ payload: 'two' }]);
      }
      if (close) {
        ctx.closeWorkflowStream(name);
      }
    });
    await withWorker({ taskQueue, workflows: [slow] }, async () => {
      const read = async (id: string, name: string, close: boolean): Promise<unknown[]> => {
        const handle = await client().start(slow, { workflowId: `${taskQueue}-${id}`, taskQueue, args: [name, close] });
        const seen: unknown[] = [];
        for await (const { payload } of handle.workflowStream('log').items()) {
          seen.push(payload);
        }
        return seen;
      };
      const [closed, left] = await Promise.all([read('closed', 'log', true), read('left', 'log', false), assert.rejects(read('none', '', false), /stream_not_found/)]);
      assert.deepEqual([closed, left], [['one', 'two'], ['one', 'two']]);
    });
  });

  test('a client appends with keys, within the limit, until the stream has ended', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    await withWorker({ taskQueue, workflows: [report], activities }, async () => {
      const handle = await client().start(report, { workflowId: taskQueue, taskQueue, args: [true] });
      const stream = handle.workflowStream('notes');
      const refused = (status: number, reason: string) => (error: unknown) => error instanceof ServerError && error.status === status && error.reason === reason;
      await assert.rejects(stream.describe(), refused(404, 'stream_not_found'));
      const items = [{ payload: 'a', idempotencyKey: 'a' }, { payload: 'b', idempotencyKey: 'b' }];
      assert.deepEqual((await stream.append(items)).offsets, [0, 1]);
      const again = await stream.append([...items, { payload: 'c', idempotencyKey: 'c' }]);
      assert.deepEqual([again.offsets, again.accepted, again.deduped], [[0, 1, 2], 1, 2]);
      await assert.rejects(stream.append([{ payload: 'd' }], { maxPendingItems: 3 }), refused(429, 'stream_full'));
      assert.equal((await stream.fail('gone', { retentionSeconds: 60 })).errorReason, 'gone');
      await assert.rejects(stream.append([{ payload: 'd' }]), refused(409, 'stream_errored'));
      const page = await stream.read<string>();
      assert.deepEqual([page.items.map((item) => item.payload), page.items[0]?.origin, page.isLast], [['a', 'b', 'c'], 'external', true]);
      await handle.terminate('done');
    });
  });

  test('a completion that is sent again writes its items once', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    let lost = 0;
    const fetching: typeof fetch = async (input, init) => {
      const answer = await fetch(input, init);
      if (/\/workflow-tasks\/[^/]+\/complete$/.test(String(input)) && ++lost % 2 === 1) {
        throw new TypeError('the answer was lost');
      }
      return answer;
    };
    await withWorker({ taskQueue, workflows: [report], activities, fetch: fetching }, async () => {
      const handle = await client().start(report, { workflowId: taskQueue, taskQueue, args: [false] });
      assert.equal(await handle.result({ timeoutMs: 40_000 }), 'done');
      assert.ok(lost > 1);
      assert.deepEqual((await collect(handle.workflowStream('progress').items())).map((item) => item.offset), [0, 1, 2, 3]);
    });
  });

  test('a reader follows every run of a continued workflow, and learns how an incomplete stream ended', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    await withWorker({ taskQueue, workflows: [rounds, unfinished] }, async () => {
      const handle = await client().start(rounds, { workflowId: taskQueue, taskQueue, args: [1] });
      const items = await collect(handle.workflowStream('log').items());
      assert.deepEqual(items.map(({ payload }) => payload), [1, 2, 3].flatMap((round) => Array.from({ length: 150 }, (_, index) => [round, index])));
      assert.equal(new Set(items.map(({ runId }) => runId)).size, 3);
      for (const [how, expected] of [['fail', WorkflowStreamFailedError], ['throw', WorkflowFailedError], ['return', null]] as const) {
        const run = await client().start(unfinished, { workflowId: `${taskQueue}-${how}`, taskQueue, args: [how] });
        const reading = collect(run.workflowStream('log').items());
        await (expected === null ? reading : assert.rejects(reading, expected));
      }
    });
  });

  test('an append before, in and after a cancellation scope', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    await withWorker({ taskQueue, workflows: [scoped], activities }, async () => {
      const handle = await client().start(scoped, { workflowId: taskQueue, taskQueue });
      await handle.result({ timeoutMs: 30_000 });
      assert.deepEqual((await handle.workflowStream('scoped').read()).items.map((item) => item.payload), ['before', 'inside', 'after']);
    });
  });

  test('an append to a stream that has ended fails the workflow task with the reason', { timeout: 60_000 }, async () => {
    const taskQueue = unique('streams');
    const reasons: unknown[] = [];
    const logger = { warn: (message: string, fields?: Record<string, unknown>) => void (message === 'workflow task failed' && reasons.push(fields?.['message'])) };
    await withWorker({ taskQueue, workflows: [late], activities, logger }, async () => {
      const handle = await client().start(late, { workflowId: taskQueue, taskQueue });
      await assert.rejects(handle.result({ timeoutMs: 6_000 }));
      assert.match(String(reasons[0]), /stream_closed/);
      await handle.terminate('done');
    });
  });
});
