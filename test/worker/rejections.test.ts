// A rejected promise that workflow or activity code leaves behind fails the
// task or attempt it came from, and nothing else in the process changes.

import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineActivity, defineQuery, defineWorkflow, encodeArguments, implementActivity, toEnvelope, Worker, type WorkerOptions } from '../../src/index.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const leave = async (message: string): Promise<never> => {
  throw new Error(message);
};

function spawn(fixture: string, args: string[], flags: string[] = []): { status: number | null; output: string } {
  const child = spawnSync(process.execPath, [...flags, join(import.meta.dirname, 'fixtures', fixture), ...args], { encoding: 'utf8', timeout: 60_000 });
  return { status: child.status, output: child.stdout + child.stderr };
}

/** Runs a worker until `finished`, and returns what it logged. */
async function serve(server: FakeServer, options: Partial<WorkerOptions>, finished: () => boolean): Promise<Array<[string, Record<string, unknown>]>> {
  // The test runner listens for unhandled rejections and would fail the test.
  const listeners = process.listeners('unhandledRejection');
  process.removeAllListeners('unhandledRejection');
  const errors: Array<[string, Record<string, unknown>]> = [];
  const controller = new AbortController();
  const done = new Worker({
    endpoint: 'http://server',
    token: 'secret',
    taskQueue: 'q',
    workerId: 'worker-1',
    fetch: server.fetch,
    logger: { error: (message, fields) => void errors.push([message, fields as Record<string, unknown>]) },
    ...options,
  }).run({ signal: controller.signal });
  const until = Date.now() + 10_000;
  try {
    while (!finished()) {
      assert.ok(Date.now() < until, server.received.map((request) => request.path).join('\n'));
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
  } finally {
    controller.abort();
    await done;
    for (const listener of listeners) {
      process.on('unhandledRejection', listener);
    }
  }
  return errors;
}

const sent = (server: FakeServer, path: string): Record<string, unknown>[] => server.received.filter((request) => request.path.endsWith(path)).map((request) => request.body);
const started: Array<[string, Record<string, unknown>]> = [['WorkflowStarted', {}]];

describe('unhandled rejections in workflow code', () => {
  test('fail the workflow task, with the stack in the log, and another run completes', async () => {
    let broken = true;
    const flow = defineWorkflow('test.flow', async (_ctx, name: string) => {
      if (name === 'bad' && broken) {
        void leave('left behind');
      }
      return name;
    });
    const server = new FakeServer();
    for (const run of ['bad', 'good']) {
      server.workflowTasks.push(workflowTask({ run, type: 'test.flow', arguments: encodeArguments([run]), events: started }));
    }
    const errors = await serve(server, { workflows: [flow] }, () => {
      if (broken && sent(server, '/fail').length === 1 && sent(server, '/complete').length === 1) {
        broken = false;
        server.workflowTasks.push(workflowTask({ run: 'bad', type: 'test.flow', arguments: encodeArguments(['bad']), events: started, attempt: 2 }));
      }
      return sent(server, '/complete').length === 2;
    });
    const [failure, ...more] = sent(server, '/fail');
    assert.deepEqual(more, []);
    assert.deepEqual(failure?.['failure'], {
      type: 'UnhandledRejection',
      message: 'workflow code left a promise that rejected and that nothing handles: Error: left behind',
      reason: 'unhandled_rejection',
    });
    assert.equal(errors.length, 1);
    const [message, fields] = errors[0] as [string, Record<string, unknown>];
    assert.equal(message, 'workflow code left a promise that rejected and that nothing handles');
    assert.equal(fields['workflowType'], 'test.flow');
    assert.equal(fields['workflowId'], 'wf-bad');
    assert.equal(fields['runId'], 'bad');
    assert.match(String(fields['error']), /Error: left behind\n\s+at leave .*rejections\.test\.ts/);
  });

  test('count also when the promise is handled only after a later step', async () => {
    const nap = defineWorkflow('test.nap', async (ctx) => {
      const work = leave('handled too late');
      await ctx.sleep(1);
      await work.catch(() => undefined);
    });
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'one', type: 'test.nap', arguments: encodeArguments([]), events: started }));
    await serve(server, { workflows: [nap] }, () => sent(server, '/fail').length === 1);
    assert.equal(sent(server, '/complete').length, 0);
  });

  test('drop the kept run, so the next attempt replays from the start', async () => {
    let broken = true;
    let calls = 0;
    const work = defineActivity<[], string>('test.work');
    const flow = defineWorkflow('test.kept', async (ctx) => {
      calls++;
      const value = await ctx.activity(work);
      if (broken) {
        void leave('after a step');
      }
      return value;
    });
    const step = { sequence: 1, activity_type: 'test.work', activity_execution_id: 'a-1' };
    const later: Array<[string, Record<string, unknown>]> = [...started, ['ActivityScheduled', step], ['ActivityCompleted', { ...step, result: toEnvelope('done') }]];
    const task = (events: typeof later, attempt = 1): Record<string, unknown> => workflowTask({ run: 'one', type: 'test.kept', arguments: encodeArguments([]), events, attempt });
    const server = new FakeServer();
    server.workflowTasks.push(task(started));
    let stage = 0;
    await serve(server, { workflows: [flow] }, () => {
      if (stage === 0 && sent(server, '/complete').length === 1) {
        stage = 1;
        server.workflowTasks.push(task(later));
      }
      if (stage === 1 && sent(server, '/fail').length === 1) {
        stage = 2;
        assert.equal(calls, 1, 'the kept run took the second task');
        broken = false;
        server.workflowTasks.push(task(later, 2));
      }
      return stage === 2 && sent(server, '/complete').length === 2;
    });
    assert.equal(calls, 2);
  });

  test('are logged with the run and the stack once the worker has dropped the run', async () => {
    const flow = defineWorkflow('test.dropped', async () => {
      // Native work that goes on after the run has completed.
      void new Promise((resolve) => setTimeout(resolve, 30)).then(() => leave('long after'));
      return 'done';
    });
    const server = new FakeServer();
    server.workflowTasks.push(workflowTask({ run: 'one', type: 'test.dropped', arguments: encodeArguments([]), events: started }));
    const from = Date.now();
    const errors = await serve(server, { workflows: [flow], stickyCacheSize: 0 }, () => sent(server, '/complete').length === 1 && Date.now() - from > 150);
    assert.equal(sent(server, '/fail').length, 0);
    assert.equal(errors.length, 1);
    const fields = errors[0]?.[1] ?? {};
    assert.equal(fields['workflowId'], 'wf-one');
    assert.equal(fields['runId'], 'one');
    assert.match(String(fields['error']), /Error: long after\n\s+at leave /);
  });

  test('fail a query, and not the worker', async () => {
    const state = defineQuery<[], string>('state');
    const flow = defineWorkflow(
      'test.query',
      async (ctx) => {
        ctx.setQueryHandler(state, () => {
          void leave('in a query');
          return 'state';
        });
        await ctx.sleep(60);
      },
      { queries: [state] },
    );
    const server = new FakeServer();
    server.queryTasks.push({
      query_task_id: 'qt-1',
      query_task_attempt: 1,
      lease_owner: 'worker-1',
      workflow_id: 'wf-one',
      run_id: 'one',
      workflow_type: 'test.query',
      query_name: 'state',
      workflow_arguments: encodeArguments([]),
      query_arguments: encodeArguments([]),
      history_events: [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }],
    });
    await serve(server, { workflows: [flow] }, () => sent(server, '/fail').length === 1);
    assert.match(JSON.stringify(sent(server, '/fail')[0]), /in a query/);
  });
});

describe('unhandled rejections in activity code', () => {
  const work = defineActivity<[string], string>('test.work');

  test('fail the attempt while the function runs, and abort its signal', async () => {
    let aborted = false;
    const activity = implementActivity(work, async (context, name) => {
      context.signal.addEventListener('abort', () => {
        aborted = true;
      });
      void leave(`${name} left this behind`);
      if (name === 'slow') {
        await new Promise((resolve) => setTimeout(resolve, 100));
        // The attempt has failed already; this one is only logged.
        void leave('a second one');
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      return name;
    });
    for (const name of ['slow', 'quick']) {
      aborted = false;
      const server = new FakeServer();
      server.activityTasks.push(activityTask({ id: 'one', type: 'test.work', arguments: encodeArguments([name]) }));
      const from = Date.now();
      const errors = await serve(server, { activities: [activity] }, () => sent(server, '/fail').length === 1 && (name === 'quick' || Date.now() - from > 200));
      assert.match(JSON.stringify(sent(server, '/fail')[0]?.['failure']), new RegExp(`${name} left this behind`));
      assert.equal(sent(server, '/complete').length, 0);
      assert.equal(errors.length, name === 'slow' ? 2 : 1);
      assert.equal(errors[0]?.[1]['activityType'], 'test.work');
      assert.match(String(errors[0]?.[1]['error']), /\n\s+at leave /);
      assert.equal(aborted, true);
    }
  });
});

describe('every other rejection', () => {
  test('reaches Node.js once, whatever arrives together with it and whichever worker stops', () => {
    for (const seed of ['1', '2', '3']) {
      const { status, output } = spawn('rejection-bursts.ts', [seed]);
      assert.equal(status, 0, output);
      const { total, wrong, listeners } = JSON.parse(output) as { total: number; wrong: string[]; listeners: number };
      assert.ok(total > 1_500, `${total}`);
      assert.deepEqual(wrong, [], `seed ${seed}`);
      assert.equal(listeners, 0);
    }
  });

  test('is treated by Node.js as it is without a worker', () => {
    // Process ids, positions in the source and Node's own frames differ from run to run.
    const stable = (output: string): string => output.replace(/\(node:\d+\)/g, '(node)').replace(/rejection id: \d+/g, 'rejection id').split('\n').filter((line) => !/^\s+(at |\^)/.test(line)).join('\n');
    const cases = [
      ...['error', 'string', 'undefined', 'object'].map((reason) => [[], reason, 'none'] as const),
      ...['unhandledRejection', 'uncaughtException'].map((application) => [[], 'error', application] as const),
      ...['strict', 'warn', 'none'].map((mode) => [[`--unhandled-rejections=${mode}`], 'error', 'none'] as const),
    ];
    for (const [flags, reason, application] of cases) {
      const off = spawn('foreign-rejection.ts', ['off', reason, application], [...flags]);
      const on = spawn('foreign-rejection.ts', ['on', reason, application], [...flags]);
      assert.deepEqual({ ...on, output: stable(on.output) }, { ...off, output: stable(off.output) }, `${flags.join()} ${reason} ${application}`);
    }
  });

  test("goes to Node.js from workflow code too with unhandledRejections: 'process'", () => {
    const task = spawn('leaving-worker.ts', ['task']);
    assert.equal(task.status, 0, task.output);
    assert.match(task.output, /still running 1/);
    const host = spawn('leaving-worker.ts', ['process']);
    assert.equal(host.status, 1);
    assert.match(host.output, /left behind/);
  });
});
