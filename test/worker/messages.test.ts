/** What a worker says about a failed attempt, and about being stopped. */
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { ApplicationFailure, defineActivity, encodeArguments, implementActivity, Worker, type WorkerLogger } from '../../src/index.ts';
import { activityTask, FakeServer } from './fake-server.ts';

type Entry = { message: string; fields: Record<string, unknown> };

function recorder(): { entries: Entry[]; logger: WorkerLogger } {
  const entries: Entry[] = [];
  const record = (message: string, fields?: Record<string, unknown>): void => void entries.push({ message, fields: fields ?? {} });
  return { entries, logger: { info: record, warn: record, error: record } };
}

const charge = defineActivity<[], string>('test.charge');

async function failedAttempt(task: Record<string, unknown>, error: Error): Promise<Record<string, unknown>> {
  const { entries, logger } = recorder();
  const server = new FakeServer();
  server.activityTasks.push({ ...activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }), ...task });
  const worker = new Worker({ endpoint: 'http://server', taskQueue: 'q', fetch: server.fetch, logger, activities: [implementActivity(charge, async () => Promise.reject(error))] });
  const stop = new AbortController();
  const done = worker.run({ signal: stop.signal });
  await server.until('/fail');
  stop.abort();
  await done;
  const entry = entries.find(({ message }) => message === 'activity attempt failed');
  assert.ok(entry);
  return entry.fields;
}

const policy = (max_attempts: number | null, more: Record<string, unknown> = {}): Record<string, unknown> => ({ max_attempts, backoff_seconds: [1, 5], non_retryable_error_types: [], ...more });

test('a failed attempt says what follows', async () => {
  const declined = new Error('card declined');
  const cases: Array<[Record<string, unknown>, Error, string | undefined]> = [
    [{ attempt_number: 1, retry_policy: policy(4) }, declined, 'attempt 2 of 4 follows in 1 s'],
    [{ attempt_number: 3, retry_policy: policy(4) }, declined, 'attempt 4 of 4 follows in 5 s'],
    [{ attempt_number: 1, retry_policy: policy(4, { backoff_seconds: [] }) }, declined, 'attempt 2 of 4 follows'],
    [{ attempt_number: 4, retry_policy: policy(4) }, declined, 'no retry: it was the last of 4 attempts'],
    [{ attempt_number: 1, retry_policy: policy(1) }, declined, 'no retry: its retryPolicy allows one attempt'],
    [{ attempt_number: 1, retry_policy: policy(4) }, new ApplicationFailure('no', { type: 'Declined', nonRetryable: true }), 'no retry: the failure is non-retryable'],
    [{ attempt_number: 1, retry_policy: policy(4, { non_retryable_error_types: ['Declined'] }) }, new ApplicationFailure('no', { type: 'Declined' }), 'no retry: the failure is non-retryable'],
    [{ attempt_number: 50, retry_policy: policy(null) }, declined, 'attempt 51 follows in 5 s'],
    [{ attempt_number: 1, retry_policy: policy(null, { non_retryable_error_types: ['Declined'] }) }, new ApplicationFailure('no', { type: 'Declined' }), 'no retry: the failure is non-retryable'],
    [{ attempt_number: 2 }, declined, undefined],
  ];
  for (const [task, error, next] of cases) {
    const fields = await failedAttempt(task, error);
    assert.equal(fields['next'], next);
    assert.equal(fields['attempt'], task['attempt_number']);
    const [first, ...calls] = String(fields['stack']).split('\n');
    assert.equal(first, String(error.stack).split('\n')[0]);
    assert.ok(calls.length > 0 && calls.every((line) => line.includes('messages.test.ts')), "only the author's own calls");
  }
});

test('an error whose stack names no call of the author keeps its stack', async () => {
  const error = new Error('no');
  error.stack = 'Error: no\n    at node:internal/process/task_queues:103:5';
  assert.equal((await failedAttempt({ attempt_number: 1, retry_policy: policy(4) }, error))['stack'], error.stack);
});

test('a stopped worker says how many activities it waits for', async () => {
  const { entries, logger } = recorder();
  const server = new FakeServer();
  server.activityTasks.push(activityTask({ id: 'x', type: 'test.charge', arguments: encodeArguments([]) }));
  const finish = Promise.withResolvers<string>();
  const started = Promise.withResolvers<void>();
  const run = async (): Promise<string> => {
    started.resolve();
    return await finish.promise;
  };
  const worker = new Worker({ endpoint: 'http://server', taskQueue: 'q', fetch: server.fetch, logger, activities: [implementActivity(charge, run)] });
  const stop = new AbortController();
  const done = worker.run({ signal: stop.signal });
  await started.promise;
  stop.abort();
  setTimeout(() => finish.resolve('ok'), 50);
  await done;
  assert.deepEqual(
    entries.filter(({ message }) => message.startsWith('stopping')),
    [{ message: 'stopping: waiting for 1 running activity to finish', fields: { forAtMostSeconds: 25 } }],
  );
  assert.equal(server.calls('/complete').length, 1);
});

test('a worker stopped before the Server answered ends without an error', async () => {
  const { entries, logger } = recorder();
  const tried = Promise.withResolvers<void>();
  const refuse = async (): Promise<Response> => {
    tried.resolve();
    throw new TypeError('fetch failed');
  };
  const worker = new Worker({ endpoint: 'http://server:8080/base', taskQueue: 'q', fetch: refuse, logger, activities: [implementActivity(charge, () => 'ok')] });
  const stop = new AbortController();
  const done = worker.run({ signal: stop.signal });
  await tried.promise;
  setTimeout(() => stop.abort(), 20);
  await done;
  assert.match(String(entries[0]?.fields['error']), /no answer from http:\/\/server:8080: fetch failed$/);
});

test('a worker stopped while it registers ends without an error', async () => {
  const asked = Promise.withResolvers<void>();
  const hang = (_url: unknown, init?: RequestInit): Promise<Response> =>
    new Promise((_resolve, reject) => {
      asked.resolve();
      init?.signal?.addEventListener('abort', () => reject(init.signal?.reason as Error));
    });
  const worker = new Worker({ endpoint: 'http://server', taskQueue: 'q', fetch: hang as typeof fetch, logger: recorder().logger, activities: [implementActivity(charge, () => 'ok')] });
  const stop = new AbortController();
  const done = worker.run({ signal: stop.signal });
  await asked.promise;
  stop.abort();
  await done;
});
