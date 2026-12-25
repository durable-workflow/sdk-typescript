// A worker process stands still while it waits for work, as in a paused
// virtual machine, and the Server hands it a task in that time
// (sdk-typescript#236). The task must not wait for the end of its lease.

import assert from 'node:assert/strict';
import { type ChildProcess, spawn } from 'node:child_process';
import { join } from 'node:path';
import { before, describe, test, type TestContext } from 'node:test';

import { implementActivity } from '../../src/index.ts';
import { flow, step } from './frozen-worker.child.ts';
import { closed, control, history, skip, start, unique, withWorker } from './support.ts';

/** Longer than the worker's poll and its registration last without it. */
const FROZEN_MS = 85_000;
/** The Server gives a workflow task back when it misses the worker's heartbeats, well before the task's lease ends. */
const WORKFLOW_LIMIT_MS = 50_000;
const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Starts the worker, and returns once it waits for work. */
async function idle(queue: string, kind: 'activity' | 'workflow'): Promise<{ child: ChildProcess; log: () => string }> {
  const child = spawn(process.execPath, [join(import.meta.dirname, 'frozen-worker.child.ts'), queue, kind], { stdio: ['ignore', 'pipe', 'inherit'] });
  let text = '';
  child.stdout?.setEncoding('utf8').on('data', (part: string) => {
    text += part;
  });
  for (let tries = 0; !text.includes('worker registered'); tries++) {
    assert.ok(tries < 100, `the worker didn't start: ${text}`);
    await sleep(100);
  }
  await sleep(1_000);
  return { child, log: () => text };
}

let confirms = false;
before(async () => {
  if (skip === false) {
    const info = await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
    confirms = /"late_delivery":true/.test(JSON.stringify(info));
  }
});

describe('a worker that stands still while it waits for work', { skip, concurrency: true }, () => {
  /** Freezes a worker for `kind`, starts the workflow, and lets the frozen worker get the task. */
  async function frozen(t: TestContext, kind: 'activity' | 'workflow', body: (run: { queue: string; child: ChildProcess; at: number; ends: () => Promise<number> }) => Promise<void>): Promise<void> {
    const queue = unique('frozen');
    const { child, log } = await idle(queue, kind);
    t.after(() => child.kill('SIGKILL'));
    const rest = kind === 'activity' ? { workflows: [flow] } : { activities: [implementActivity(step, async () => 'other')] };
    await withWorker({ taskQueue: queue, ...rest }, async () => {
      await sleep(1_000);
      child.kill('SIGSTOP');
      const at = Date.now();
      const runId = await start(queue, 'frozen.flow', queue, []);
      await sleep(3_000);
      const ends = async (): Promise<number> => {
        const from = Date.now();
        const run = await closed(queue, 60_000);
        const attempts = (await history(queue, runId)).filter((event) => event.event_type === 'ActivityStarted').map((event) => event.payload['attempt_number']);
        assert.deepEqual([run['status'], attempts], ['completed', [1]]);
        return Date.now() - from;
      };
      await body({ queue, child, at, ends });
      assert.equal(child.exitCode, null, `the worker goes on: ${log()}`);
    });
    t.diagnostic(log());
  }

  test('an activity with a single attempt runs once, soon after the worker goes on', { timeout: 200_000 }, async (t) => {
    if (!confirms) {
      t.skip('the worker confirms activities only on Server 3.79.0 and later');
      return;
    }
    let starts = 0 as number;
    const activities = [
      implementActivity(step, async () => {
        starts++;
        return 'other';
      }),
    ];
    await frozen(t, 'activity', ({ queue, child, at, ends }) =>
      withWorker({ taskQueue: queue, workflows: [flow], activities }, async () => {
        await sleep(at + FROZEN_MS - Date.now());
        assert.equal(starts, 0, 'the frozen worker has the activity');
        child.kill('SIGCONT');
        const ms = await ends();
        t.diagnostic(`it ran after ${ms} ms, ${starts > 0 ? 'on another worker' : 'on the worker that was frozen'}`);
        assert.ok(ms < 20_000, `the activity waited ${ms} ms`);
        await sleep(2_000);
      }),
    );
  });

  test('a workflow task goes to another worker while the first one is still frozen', { timeout: 200_000 }, async (t) => {
    await frozen(t, 'workflow', ({ queue, child, ends }) =>
      withWorker({ taskQueue: queue, workflows: [flow] }, async () => {
        const ms = await ends();
        t.diagnostic(`another worker had it after ${ms} ms`);
        assert.ok(ms < WORKFLOW_LIMIT_MS, `the workflow task waited ${ms} ms`);
        child.kill('SIGCONT');
        await sleep(3_000);
      }),
    );
  });

  test('a workflow task whose answer came too late goes to the same worker when it goes on', { timeout: 200_000 }, async (t) => {
    await frozen(t, 'workflow', async ({ child, at, ends }) => {
      await sleep(at + FROZEN_MS - Date.now());
      child.kill('SIGCONT');
      const ms = await ends();
      t.diagnostic(`the same worker had it after ${ms} ms`);
      assert.ok(ms < 20_000, `the workflow task waited ${ms} ms`);
    });
  });
});
