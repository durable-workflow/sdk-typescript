import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';

import { WaitWatch } from '../../src/client/wait-watch.ts';

type Fields = Record<string, unknown>;

const poller = (workflows: string[], activities: string[], status = 'active'): Fields => ({ status, supported_workflow_types: workflows, supported_activity_types: activities });
const covers = (entry: Fields | null, pollers: Fields[] = []): Fields => ({ pollers, stats: { type_coverage: { by_type: entry === null ? [] : [entry] } } });
const waitingTask = { task_queue: 'hello', workflow_type: 'greter', wait_kind: 'workflow-task', wait_reason: 'Waiting for a workflow task' };
const noType = { task_kind: 'workflow', type: 'greter', reason: 'unsupported_type' };

/** A watch whose Server answers with `run()` and `queue()`. */
function watched(t: TestContext, run: () => Fields, queue: () => Fields, timeoutMs?: number) {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const paths: string[] = [];
  const lines: string[] = [];
  const transport = {
    request: async <T>(_operation: string, path: string): Promise<T> => {
      paths.push(path);
      return (path.startsWith('/task-queues/') ? queue() : run()) as T;
    },
  };
  const watch = new WaitWatch({ transport, logger: { warn: (message) => lines.push(message) } }, 'order 42', null, timeoutMs);
  const pass = async (ms: number) => {
    t.mock.timers.tick(ms);
    await new Promise((resolve) => setImmediate(resolve));
  };
  return { watch, paths, lines, pass };
}

test('asks after 5 and after 30 seconds, and warns each time no worker runs the workflow type', async (t) => {
  const { watch, paths, lines, pass } = watched(t, () => waitingTask, () => covers(noType, [poller(['greeter'], ['greet'])]));
  await pass(4_999);
  assert.deepEqual(paths, []);
  await pass(1);
  assert.deepEqual(paths, ['/workflows/order%2042', '/task-queues/hello']);
  const line = 'workflow "order 42" waits: no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter"';
  assert.deepEqual(lines, [line]);
  await pass(25_000);
  assert.deepEqual(lines, [line, line]);
  await pass(600_000);
  assert.equal(paths.length, 4);
  watch.stop();
});

test('says nothing more once a worker has started', async (t) => {
  let entry: Fields | null = { ...noType, reason: 'no_active_pollers' };
  const { watch, lines, pass } = watched(t, () => waitingTask, () => covers(entry));
  await pass(5_000);
  assert.deepEqual(lines, ['workflow "order 42" waits: no worker polls the task queue "hello" yet']);
  entry = null;
  await pass(25_000);
  assert.equal(lines.length, 1);
  assert.equal(watch.seen, null);
  watch.stop();
});

test('names the activity that the run waits for, and no other', async (t) => {
  let reason = 'Waiting for activity gret';
  const run = () => ({ task_queue: 'hello', workflow_type: 'greeter', wait_kind: 'activity', wait_reason: reason });
  const { watch, lines, pass } = watched(t, run, () => covers({ task_kind: 'activity', type: 'gret', reason: 'unsupported_type' }, [poller(['greeter'], [])]));
  await pass(5_000);
  assert.deepEqual(lines, ['workflow "order 42" waits: no worker on the task queue "hello" runs the activity type "gret" yet; its workers run no activities']);
  reason = 'Waiting for activity greta';
  await pass(25_000);
  assert.equal(lines.length, 1);
  watch.stop();
});

test('sorts the known types of the active workers, ten at most', async (t) => {
  const names = Array.from({ length: 13 }, (_, index) => `type${String(index).padStart(2, '0')}`);
  const { watch, lines, pass } = watched(t, () => waitingTask, () => covers(noType, [poller([...names].reverse(), []), poller(['type00'], []), poller(['gone'], [], 'stale')]));
  await pass(5_000);
  assert.match(lines[0]!, /its workers run "type00", "type01", .*"type09" and 3 more$/);
  watch.stop();
});

test('stays silent when the Server refuses the route, leaves a field out, or the logger throws', async (t) => {
  let queue = (): Fields => { throw new Error('forbidden'); };
  const { watch, lines, pass } = watched(t, () => waitingTask, () => queue());
  await pass(5_000);
  queue = () => ({});
  await pass(25_000);
  assert.deepEqual(lines, []);
  watch.stop();
  const throwing = new WaitWatch({ transport: { request: async <T>(_: string, path: string) => (path.startsWith('/task-queues/') ? covers(noType) : waitingTask) as T }, logger: { warn: () => { throw new Error('full'); } } }, 'w', 'r');
  await pass(5_000);
  throwing.stop();
});

test('asks shortly before the timeout without a warning', async (t) => {
  const short = watched(t, () => waitingTask, () => covers({ ...noType, reason: 'no_active_pollers' }), 2_000);
  await short.pass(1_599);
  assert.deepEqual(short.paths, []);
  await short.pass(1);
  assert.equal(short.watch.seen, 'no worker polls the task queue "hello" yet');
  assert.deepEqual(short.lines, []);
  short.watch.stop();
});

test('asks nothing after the wait is over', async (t) => {
  const { watch, paths, pass } = watched(t, () => waitingTask, () => covers(noType), 60_000);
  watch.stop();
  await pass(100_000);
  assert.deepEqual(paths, []);
});
