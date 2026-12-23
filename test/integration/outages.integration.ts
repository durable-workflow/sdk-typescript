// Outages and lost answers between a worker and a real Native Server. An
// activity's result, a workflow task's completion and a polled task must
// reach the other side once, although a request or its answer was lost.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { Client, defineActivity, defineSignal, defineWorkflow, implementActivity, type WorkerOptions } from '../../src/index.ts';
import { client, closed, history, registered, serverToken, serverUrl, skip, start, unique, withWorker } from './support.ts';

type Fetch = NonNullable<WorkerOptions['fetch']>;

const stop = defineSignal<[]>('outage.stop');
/** Starts a step and opens a scope in the same task. A signal cancels the scope while it waits. */
const scoped = defineWorkflow(
  'outage.scoped',
  async (ctx): Promise<unknown[]> => {
    const before = ctx.activity(work, 0);
    let inScope: unknown = 'finished';
    try {
      await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(stop, () => scope.cancel('stop'));
        await scope.sleep(600);
      });
    } catch (error) {
      inScope = (error as Error).name;
    }
    return [await before, inScope, await ctx.activity(work, 0)];
  },
  { signals: [stop] },
);

/** The same, but the signal comes while a condition waits, and the cancelled scope then opens another in it. */
const nested = defineWorkflow(
  'outage.nested',
  async (ctx): Promise<unknown[]> => {
    const before = ctx.activity(work, 0);
    let inScope: unknown = 'finished';
    try {
      await ctx.cancellationScope(async (scope) => {
        let stopped = false;
        ctx.setSignalHandler(stop, () => {
          stopped = true;
          scope.cancel('stop');
        });
        await scope.condition('stopped', () => stopped);
        await scope.cancellationScope((inner) => inner.sleep(600));
      });
    } catch (error) {
      inScope = (error as Error).name;
    }
    return [await before, inScope, await ctx.activity(work, 0)];
  },
  { signals: [stop] },
);

const work = defineActivity<[number], string>('outage.work');
const once = defineActivity<[number], string>('outage.work', { retryPolicy: { maxAttempts: 1 } });
const single = defineWorkflow('outage.single', async (ctx, ms: number): Promise<string> => ctx.activity(work, ms));
const failing = defineWorkflow('outage.failing', async (ctx): Promise<string> => ctx.activity(once, -1).catch((error: unknown) => (error as Error).name));

/** Runs one workflow on a worker whose requests go through `fetchFor`, and returns what happened. */
async function run(
  fetchFor: (started: () => boolean) => Fetch,
  { workflow = single, ms = 500, within = 30_000 }: { workflow?: typeof single | typeof failing; ms?: number; within?: number } = {},
): Promise<{ result: unknown; starts: number; types: string[]; warnings: string[]; ms: number }> {
  const queue = unique('outage');
  let starts = 0;
  const warnings: string[] = [];
  const note = (message: string): void => void warnings.push(message);
  const activity = implementActivity(work, async (_context, duration) => {
    starts++;
    if (duration < 0) {
      throw new Error('broke');
    }
    await new Promise((resolve) => setTimeout(resolve, duration));
    return 'done';
  });
  return await withWorker(
    { taskQueue: queue, workflows: [single, failing], activities: [activity], pollTimeoutSeconds: 5, logger: { warn: note, error: note }, fetch: fetchFor(() => starts > 0) },
    async () => {
      await registered(queue);
      const from = Date.now();
      const runId = await start(queue, workflow.name, queue, workflow === single ? [ms] : []);
      const description = await closed(queue, within);
      assert.equal(description['status'], 'completed');
      const types = (await history(queue, runId)).map((event) => event.event_type);
      return { result: await client().handle(queue).result(), starts, types, warnings, ms: Date.now() - from };
    },
  );
}

/** Passes the first request whose path matches on to the Server, and loses the answer. */
function losesFirstAnswer(path: RegExp, body: RegExp = /./): { fetch: Fetch; answers: Array<{ status: number; text: string }> } {
  const answers: Array<{ status: number; text: string }> = [];
  return {
    answers,
    fetch: async (url, init) => {
      const answer = await fetch(url, init);
      if (!path.test(String(url))) {
        return answer;
      }
      const text = await answer.clone().text();
      if (answers.length === 0 && !body.test(text)) {
        return answer;
      }
      answers.push({ status: answer.status, text });
      if (answers.length === 1) {
        throw new TypeError('fetch failed');
      }
      return answer;
    },
  };
}

const count = (types: readonly string[], type: string): number => types.filter((entry) => entry === type).length;

describe('outages against a real Native Server', { skip }, () => {
  for (const [name, fault] of [
    ['refuses connections', async (): Promise<Response> => Promise.reject(new TypeError('fetch failed'))],
    ['answers 503', async (): Promise<Response> => new Response('{}', { status: 503, headers: { 'content-type': 'application/json' } })],
  ] as const) {
    test(`an activity that ends while the Server ${name} runs once, and its result is recorded`, async () => {
      let until = 0;
      const ended = await run(
        (started) => async (url, init) => {
          if (started() && until === 0) {
            until = Date.now() + 8_000;
          }
          return Date.now() < until ? fault() : fetch(url, init);
        },
        { ms: 1_000 },
      );
      assert.equal(ended.result, 'done');
      assert.equal(ended.starts, 1);
      assert.equal(count(ended.types, 'ActivityStarted'), 1);
      assert.equal(count(ended.types, 'ActivityCompleted'), 1);
      assert.ok(ended.warnings.includes('could not complete activity task; trying again while the claim lasts'), ended.warnings.join('\n'));
    });
  }

  test('a result the Server recorded although its answer was lost is recorded once, and is no failure', async () => {
    const lost = losesFirstAnswer(/\/activity-tasks\/[^/]+\/complete$/);
    const ended = await run(() => lost.fetch);
    assert.equal(ended.result, 'done');
    assert.deepEqual(lost.answers.map((answer) => answer.status), [200, 409]);
    const [first, repeated] = lost.answers.map((answer) => JSON.parse(answer.text) as Record<string, unknown>);
    assert.equal(first?.['recorded'], true);
    assert.equal(repeated?.['recorded'], false);
    assert.equal(repeated?.['reason'], 'stale_attempt');
    assert.equal(repeated?.['activity_status'], 'completed');
    assert.equal(repeated?.['task_id'], first?.['task_id']);
    assert.equal(repeated?.['activity_attempt_id'], first?.['activity_attempt_id']);
    assert.equal(ended.starts, 1);
    assert.equal(count(ended.types, 'ActivityCompleted'), 1);
    assert.deepEqual(ended.warnings, ['could not complete activity task; trying again while the claim lasts']);
  });

  test('a failure the Server recorded although its answer was lost is recorded once', async () => {
    const lost = losesFirstAnswer(/\/activity-tasks\/[^/]+\/fail$/);
    const ended = await run(() => lost.fetch, { workflow: failing });
    assert.equal(ended.result, 'ActivityFailure');
    assert.deepEqual(lost.answers.map((answer) => answer.status), [200, 409]);
    assert.equal(ended.starts, 1);
    assert.equal(count(ended.types, 'ActivityFailed'), 1);
    assert.deepEqual(ended.warnings, [
      'activity attempt failed',
      'could not fail activity task; trying again while the claim lasts',
      'the attempt was already closed when its failure was sent again; the Server does not say whether it recorded the first copy',
    ]);
  });

  test('a workflow task completed although its answer was lost schedules its activity once', async () => {
    const lost = losesFirstAnswer(/\/workflow-tasks\/[^/]+\/complete$/);
    const ended = await run(() => lost.fetch);
    assert.equal(ended.result, 'done');
    assert.equal(lost.answers[1]?.status, 200);
    assert.match(lost.answers[1]?.text ?? '', /already_completed/);
    assert.equal(ended.starts, 1);
    assert.equal(count(ended.types, 'ActivityScheduled'), 1);
  });

  for (const kind of ['workflow', 'activity'] as const) {
    test(`${kind === 'activity' ? 'an activity' : 'a workflow'} task whose poll answer was lost starts at once, not when its lease ends`, async () => {
      const lost = losesFirstAnswer(new RegExp(`/${kind}-tasks/poll$`), /"task":\{/);
      const ended = await run(() => lost.fetch);
      assert.equal(ended.result, 'done');
      assert.equal(ended.starts, 1);
      assert.ok(ended.ms < 15_000, `${ended.ms} ms`);
    });
  }

  const cut = (path: RegExp, attempts: number, after: 'before' | 'recorded' | 'silent', skipped = 0) => {
    let hits = -skipped;
    const fetchFor: Fetch = async (url, init) => {
      if (!path.test(String(url)) || ++hits > attempts || hits < 1) {
        return fetch(url, init);
      }
      if (after !== 'before') {
        const { signal: _signal, ...rest } = init;
        await (await fetch(url, rest)).text();
      }
      if (after === 'silent') {
        const signal = init.signal as AbortSignal;
        await new Promise((_resolve, reject) => {
          const abort = (): void => reject(signal.reason as Error);
          signal.aborted ? abort() : signal.addEventListener('abort', abort, { once: true });
        });
      }
      throw new TypeError('fetch failed');
    };
    return { fetchFor, hits: () => hits };
  };

  for (const [name, path, attempts, after, workflow = scoped, skipped = 0] of [
    ['the answer to a checkpoint before a scope is lost', /cancellation-scopes\/checkpoint$/, 1, 'recorded'],
    ['opening a scope fails', /cancellation-scopes\/open$/, 2, 'before'],
    ['the answer to opening a scope is lost', /cancellation-scopes\/open$/, 1, 'recorded'],
    ["the answer to a scope's delivery never comes", /cancellation-scopes\/prepare$/, 1, 'silent'],
    ["the answer to opening a scope in a cancelled scope never comes", /cancellation-scopes\/open$/, 1, 'silent', nested, 1],
  ] as [string, RegExp, number, 'before' | 'recorded' | 'silent', typeof scoped?, number?][]) {
    test(`a run goes on when ${name}`, async () => {
      const queue = unique('outage-scope');
      const fault = cut(path, attempts, after, skipped);
      const activity = implementActivity(work, async (_context, _ms) => 'done');
      await withWorker({ taskQueue: queue, workflows: [workflow], activities: [activity], pollTimeoutSeconds: 5, logger: {}, fetch: fault.fetchFor }, async () => {
        await registered(queue);
        const runId = await start(queue, workflow.name, queue, []);
        const opened = workflow === scoped ? 'TimerScheduled' : 'ConditionWaitOpened';
        const types = async (): Promise<string[]> => (await history(queue, runId)).map((event) => event.event_type);
        const until = Date.now() + 60_000;
        while (!(await types()).includes(opened)) {
          assert.ok(Date.now() < until, `the scope was not opened: ${(await types()).join(' ')}`);
          await new Promise((resolve) => setTimeout(resolve, 200));
        }
        await client().handle(queue).signal(stop);
        const description = await closed(queue, 60_000);
        assert.equal(description['status'], 'completed');
        assert.deepEqual(await client().handle(queue).result(), ['done', 'CancelledError', 'done']);
        const recorded = await types();
        assert.equal(count(recorded, 'ActivityScheduled'), 2);
        assert.equal(count(recorded, 'CancellationScopeOpened'), 1 + skipped);
        assert.ok(fault.hits() >= attempts, `${fault.hits()} requests`);
      });
    });
  }

  test('a worker told to stop while the Server is unreachable gives up within its grace period', async () => {
    const queue = unique('outage-stop');
    let started = false;
    let from = 0;
    const errors: string[] = [];
    const activity = implementActivity(work, async (_context, duration) => {
      started = true;
      await new Promise((resolve) => setTimeout(resolve, duration));
      return 'done';
    });
    const cut: Fetch = async (url, init) => (started ? Promise.reject(new TypeError('fetch failed')) : fetch(url, init));
    await withWorker({ taskQueue: queue, workflows: [single], activities: [activity], fetch: cut, logger: { error: (message) => void errors.push(message) } }, async () => {
      await registered(queue);
      await start(queue, single.name, queue, [500]);
      while (!started) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      await new Promise((resolve) => setTimeout(resolve, 1_500));
      from = Date.now();
    });
    const took = Date.now() - from;
    assert.ok(took < 12_000, `${took} ms`);
    assert.ok(errors.some((message) => message.includes('activity')), errors.join('\n'));
    await client().handle(queue).terminate('test over');
  });

  test('a completion lost after a long poll is sent again while the lease lasts', { timeout: 60_000 }, async () => {
    const queue = unique('outage');
    let lose = false;
    const sent: number[] = [];
    const fetching: Fetch = async (url, init) => {
      if (lose && /\/workflow-tasks\/[^/]+\/complete$/.test(String(url))) {
        sent.push(Date.now());
        if (sent.length === 1) {
          throw new TypeError('fetch failed');
        }
      }
      return fetch(url, init);
    };
    await withWorker({ taskQueue: queue, workflows: [scoped], activities: [implementActivity(work, async (_context, _duration) => 'done')], pollTimeoutSeconds: 30, fetch: fetching }, async () => {
      const handle = await client().start(scoped, { workflowId: queue, taskQueue: queue, args: [] });
      // The Server leases the tasks of a run that is being cancelled for 10 seconds. The poll waits longer.
      await new Promise((resolve) => setTimeout(resolve, 12_000));
      lose = true;
      await handle.requestCancellation('stop', { cleanupTimeoutSeconds: 60 });
      await assert.rejects(handle.result());
      assert.ok((sent[1] as number) - (sent[0] as number) < 5_000, `sent again after ${(sent[1] as number) - (sent[0] as number)} ms`);
    });
  });

  test('an activity goes on while its heartbeats get no answer for 10 seconds', { timeout: 60_000 }, async () => {
    const queue = unique('outage-beat');
    const refused = new Response(null, { status: 503 });
    let until = 0;
    let attempts = 0;
    let lost = 0;
    const fetching: Fetch = async (url, init) => {
      if (Date.now() < until && /\/activity-tasks\/[^/]+\/(heartbeat|status)$/.test(String(url))) {
        lost++;
        return refused.clone();
      }
      return fetch(url, init);
    };
    const beating = implementActivity(work, async (context, duration) => {
      attempts++;
      const ends = Date.now() + duration;
      until = Date.now() + 10_000;
      while (Date.now() < ends && !context.signal.aborted) {
        await context.heartbeat();
        await new Promise((resolve) => setTimeout(resolve, 1_000));
      }
      return 'done';
    });
    await withWorker({ taskQueue: queue, workflows: [single], activities: [beating], logger: {}, fetch: fetching }, async () => {
      const handle = await client().start(single, { workflowId: queue, taskQueue: queue, args: [20_000] });
      assert.equal(await handle.result(), 'done');
    });
    assert.equal(attempts, 1);
    assert.ok(lost >= 5, `${lost} heartbeats lost`);
  });

  test('a client gets its result although the Server was away for 20 seconds', { timeout: 60_000 }, async () => {
    const queue = unique('outage-result');
    let until = 0;
    const lines: string[] = [];
    const note = (message: string): void => void lines.push(message);
    const patient = new Client({
      endpoint: serverUrl as string,
      token: serverToken,
      logger: { warn: note, info: note },
      fetch: async (url, init) => (Date.now() < until ? Promise.reject(new TypeError('fetch failed')) : fetch(url, init)),
    });
    await withWorker({ taskQueue: queue, workflows: [single], activities: [implementActivity(work, async () => 'done')] }, async () => {
      const handle = await patient.start(single, { workflowId: queue, taskQueue: queue, args: [0] });
      until = Date.now() + 20_000;
      assert.equal(await handle.result(), 'done');
      assert.ok(Date.now() >= until);
    });
    assert.deepEqual(lines, [`the Server gives no answer; waiting for workflow "${queue}" goes on`, `the Server answers again; waiting for workflow "${queue}" goes on`]);
  });
});
