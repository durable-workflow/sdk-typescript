// Start options, signal-with-start and schedules against a real Native
// Server.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, ServerError } from '../../src/index.ts';
import { client, control, eventually, registered, skip, unique, withWorker } from './support.ts';

const add = defineSignal<[string]>('it.start.add');

const collector = defineWorkflow(
  'it.start.collector',
  async (ctx, wanted: number) => {
    const items: string[] = [];
    while (items.length < wanted) {
      const [item] = await ctx.waitForSignal(add);
      items.push(item);
    }
    return items;
  },
  { signals: [add] },
);

const echo = defineWorkflow('it.start.echo', async (_ctx, value: string) => `echo:${value}`);

describe('start options, signal-with-start and schedules against a real Native Server', { skip }, () => {
  test('a start records its memo and search attributes', async () => {
    const attribute = `TsIt${Date.now().toString(36)}`;
    await control()
      .request('register search attribute', '/search-attributes', { plane: 'control', body: { name: attribute, type: 'keyword' } })
      .catch((error: unknown) => {
        if (!(error instanceof ServerError && error.status === 409)) {
          throw error;
        }
      });
    const taskQueue = unique('ts-it-start');
    await withWorker({ taskQueue, workflows: [echo] }, async () => {
      await registered(taskQueue);
      const handle = await client().start(echo, {
        workflowId: unique('memo'),
        taskQueue,
        args: ['m'],
        memo: { customer: 'acme', tier: 2 },
        searchAttributes: { [attribute]: 'gold' },
      });
      assert.equal(await handle.result(), 'echo:m');
      const raw = (await handle.describe()).raw;
      assert.deepEqual(raw['memo'], { customer: 'acme', tier: 2 });
      assert.equal((raw['search_attributes'] as Record<string, unknown>)[attribute], 'gold');
    });
  });

  test('signal-with-start starts a run, then signals the open run with the same call', async () => {
    const taskQueue = unique('ts-it-sws');
    await withWorker({ taskQueue, workflows: [collector] }, async () => {
      await registered(taskQueue);
      const workflowId = unique('sws');
      const first = await client().signalWithStart(collector, add, { workflowId, taskQueue, args: [2], signalArgs: ['a'] });
      assert.equal(first.receipt.startOutcome, 'started_new');
      const second = await client().signalWithStart(collector, add, { workflowId, taskQueue, args: [2], signalArgs: ['b'] });
      assert.equal(second.receipt.startOutcome, 'returned_existing_active');
      assert.equal(second.handle.runId, first.handle.runId);
      assert.deepEqual(await first.handle.result({ signal: AbortSignal.timeout(60_000) }), ['a', 'b']);
    });
  });

  test('a schedule is created, described, triggered, paused, updated, listed and deleted', async () => {
    const taskQueue = unique('ts-it-schedule');
    await withWorker({ taskQueue, workflows: [echo] }, async () => {
      await registered(taskQueue);
      const scheduleId = unique('schedule');
      let started: string | undefined;
      const handle = await client().createSchedule({
        scheduleId,
        spec: { intervals: [{ everySeconds: 3600 }] },
        action: { workflow: echo, taskQueue, args: ['tick'] },
        overlapPolicy: 'allow_all',
        note: 'created by the TypeScript SDK tests',
      });
      try {
        assert.equal(handle.scheduleId, scheduleId);
        const described = await handle.describe();
        assert.equal(described.workflowType, 'it.start.echo');
        assert.deepEqual(described.intervals.map((interval) => interval.every), ['PT3600S']);
        assert.equal(described.overlapPolicy, 'allow_all');

        const triggered = await handle.trigger();
        assert.ok(triggered.workflowId !== null, JSON.stringify(triggered));
        started = triggered.workflowId;
        assert.equal(await client().handle(triggered.workflowId).result({ signal: AbortSignal.timeout(60_000) }), 'echo:tick');

        await handle.pause('maintenance');
        assert.equal((await handle.describe()).status, 'paused');
        await handle.resume();
        await handle.update({ note: 'updated', maxRuns: 5 });
        const updated = await handle.describe();
        assert.equal(updated.status, 'active');
        assert.equal(updated.note, 'updated');

        const listed = await eventually(async () => {
          const page = await client().listSchedules({ workflowType: 'it.start.echo', pageSize: 100 });
          return page.schedules.some((schedule) => schedule.scheduleId === scheduleId) ? page : undefined;
        });
        assert.ok(listed.schedules.length >= 1);
      } finally {
        await handle.delete();
      }
      const history = [];
      for await (const event of handle.history({ pageSize: 2 })) {
        history.push(event);
      }
      assert.deepEqual(history.map((event) => event.sequence), history.map((_, index) => index + 1));
      const types = history.map((event) => event.eventType);
      assert.equal(types[0], 'ScheduleCreated');
      assert.equal(types.at(-1), 'ScheduleDeleted');
      assert.ok(types.includes('SchedulePaused') && types.includes('ScheduleResumed') && types.includes('ScheduleUpdated'), types.join());
      assert.equal(history.find((event) => event.eventType === 'ScheduleTriggered')?.workflowId, started);
      await assert.rejects(handle.describe(), (error: unknown) => error instanceof ServerError && error.status === 404);
    });
  });
});
