// Promises that workflow and activity code leaves behind, against a real
// Native Server: the task or attempt fails, the worker goes on, and the runs
// complete once the code is fixed.

import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, withActivityOptions } from '../../src/index.ts';
import { client, eventually, history, skip, unique, withWorker } from './support.ts';

let broken = true;
const attempts = new Map<string, number>();
const leave = async (message: string): Promise<never> => {
  throw new Error(message);
};
const step = defineActivity<[string], string>('it.rejections.step');
const retried = withActivityOptions(step, { retryPolicy: { maxAttempts: 3, backoffSeconds: [1] } });

const flow = defineWorkflow('it.rejections.flow', async (ctx, kind: string, name: string) => {
  if (kind === 'at-start' && broken) {
    void leave('left at the start');
  }
  if (kind === 'late') {
    const work = leave('handled too late');
    if (broken) {
      await ctx.sleep(1);
    }
    await work.catch(() => undefined);
  }
  const first = await ctx.activity(step, 'plain');
  if (kind === 'after-step' && broken) {
    void leave('left after a step');
  }
  return `${first} ${await ctx.activity(retried, name)}`;
});

const activity = implementActivity(step, async (_context, name) => {
  const attempt = (attempts.get(name) ?? 0) + 1;
  attempts.set(name, attempt);
  if (name.endsWith('/activity') && attempt === 1) {
    void leave('left in an activity');
    await new Promise((resolve) => setTimeout(resolve, 200));
  }
  return 'done';
});

describe('rejections that nothing handles', { skip }, () => {
  // The test runner listens for them too, and would fail the test.
  let listeners: NodeJS.UnhandledRejectionListener[] = [];
  beforeEach(() => {
    listeners = process.listeners('unhandledRejection');
    process.removeAllListeners('unhandledRejection');
    broken = true;
  });
  afterEach(() => {
    for (const listener of listeners) {
      process.on('unhandledRejection', listener);
    }
  });

  for (const stickyCacheSize of [100, 0]) {
    test(`fail their task and nothing else (${stickyCacheSize === 0 ? 'cold' : 'warm'})`, { timeout: 120_000 }, async () => {
      const taskQueue = unique('rejections');
      const failed = new Set<string>();
      const logger = {
        error: (message: string, fields?: Record<string, unknown>) => {
          if (/left a promise that rejected/.test(message)) {
            assert.match(String(fields?.['error']), /\n\s+at leave /);
            failed.add(String(fields?.['workflowId']));
          }
        },
      };
      await withWorker({ taskQueue, workflows: [flow], activities: [activity], stickyCacheSize, logger }, async () => {
        const handles = new Map<string, Awaited<ReturnType<ReturnType<typeof client>['start']>>>();
        for (const kind of ['at-start', 'late', 'after-step', 'activity', 'good']) {
          handles.set(kind, await client().start(flow, { workflowId: `${taskQueue}-${kind}`, taskQueue, args: [kind, `${taskQueue}/${kind}`] }));
        }
        assert.equal(await handles.get('good')?.result(), 'done done');
        assert.equal(await handles.get('activity')?.result(), 'done done');
        assert.equal(attempts.get(`${taskQueue}/activity`), 2);
        await eventually(async () => (failed.size === 4 ? true : undefined));
        for (const kind of ['at-start', 'late', 'after-step']) {
          assert.equal((await handles.get(kind)?.describe())?.isTerminal, false, kind);
        }
        broken = false;
        for (const kind of ['at-start', 'late', 'after-step']) {
          assert.equal(await handles.get(kind)?.result(), 'done done', kind);
        }
        const handle = handles.get('after-step');
        const events = await history(`${taskQueue}-after-step`, String(handle?.runId));
        assert.equal(events.filter((event) => event.event_type === 'ActivityCompleted').length, 2);
      });
    });
  }
});
