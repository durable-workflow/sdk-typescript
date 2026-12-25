/**
 * What a worker without a `logger` prints: a newcomer has to see why a run
 * doesn't go on.
 */
import assert from 'node:assert/strict';
import { type TestContext, test } from 'node:test';

import { defineActivity, defineWorkflow, encodeArguments, implementActivity, Worker, type WorkerOptions } from '../../src/index.ts';
import { activityTask, FakeServer, workflowTask } from './fake-server.ts';

const charge = defineActivity<[], string>('test.charge');
const broken = defineWorkflow('test.broken', async (ctx) => Promise.all([ctx.condition('ready', () => false), ctx.activity(charge)]));

async function printed(t: TestContext, options: Partial<WorkerOptions>): Promise<string[]> {
  const lines: string[] = [];
  for (const level of ['debug', 'log', 'info', 'warn', 'error'] as const) {
    t.mock.method(console, level, (message: string, ...rest: unknown[]) => void lines.push([level, message, ...rest.map((part) => (typeof part === 'string' ? part : JSON.stringify(part)))].join(' ')));
  }
  const server = new FakeServer();
  server.workflowTasks.push(workflowTask({ run: 'r1', type: 'test.broken', arguments: encodeArguments([]), events: [['WorkflowStarted', {}]] }));
  server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));
  const worker = new Worker({
    endpoint: 'http://server',
    taskQueue: 'q',
    fetch: server.fetch,
    workflows: [broken],
    activities: [implementActivity(charge, async () => Promise.reject(new Error('card declined')))],
    ...options,
  });
  const stop = new AbortController();
  const done = worker.run({ signal: stop.signal });
  await server.until('/fail', 2);
  stop.abort();
  await done;
  return lines;
}

test('a worker without a logger prints its events on the console', async (t) => {
  const lines = await printed(t, {});
  assert.equal(lines.filter((line) => /^warn \d{4}-\d\d-\d\dT[\d:.]+Z \[durable-workflow\] worker registered/.test(line)).length, 1);
  assert.match(lines.join('\n'), /warn \S+Z \[durable-workflow\] workflow task failed .*ungrouped_concurrent_await.*ctx\.all/);
  assert.match(lines.join('\n'), /warn \S+Z \[durable-workflow\] activity attempt failed .*test\.charge.*"attempt":1.*card declined[^\\]*\n\s*Error: card declined\n +at /, 'the stack is on lines of its own');
  assert.equal(lines.some((line) => line.startsWith('debug')), false);
  assert.equal(lines.some((line) => /^(info|log)/.test(line)), false, 'standard output belongs to the application');
});

test('an empty logger prints nothing', async (t) => {
  assert.deepEqual(await printed(t, { logger: {} }), []);
});
