import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, implementActivity, replay, segment, type WorkflowDefinition, type WorkflowTaskTurn } from '../../src/index.ts';
import { client, closed, control, enrollsTurns, eventTypes, eventually, history, registered, skip, stagedPatches, start, unique, withWorker } from './support.ts';

const work = defineActivity<[string], string>('it.sticky.work');
const proceed = defineSignal<[string]>('it.sticky.proceed');

const multiStep = defineWorkflow('it.sticky.multi', async (ctx, tag: string) => {
  const a = await ctx.activity(work, `${tag}-a`);
  const b = await ctx.activity(work, `${tag}-b`);
  const c = await ctx.activity(work, `${tag}-c`);
  return `${a}|${b}|${c}`;
});

const signalGated = defineWorkflow(
  'it.sticky.gated',
  async (ctx, tag: string) => {
    const a = await ctx.activity(work, `${tag}-1`);
    const [gate] = await ctx.waitForSignal(proceed);
    const b = await ctx.activity(work, `${tag}-${gate}`);
    return `${a}|${b}`;
  },
  { signals: [proceed] },
);

const activities = [implementActivity(work, async (_ctx, label) => `done:${label}`)];

interface ObservedPoll {
  stickyReplayMode: unknown;
  historyAfter: unknown;
  historyLast: unknown;
  deliveredCount: number;
}

function observingFetch(polls: ObservedPoll[], claims: Array<Record<string, unknown>>): typeof fetch {
  return async (input, init) => {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const path = new URL(url).pathname;
    if (path.endsWith('/complete') && path.includes('/workflow-tasks/') && typeof init?.body === 'string') {
      const body = JSON.parse(init.body) as Record<string, unknown>;
      if (body['sticky_cache'] !== undefined) {
        claims.push(body['sticky_cache'] as Record<string, unknown>);
      }
    }
    const response = await fetch(input, init);
    if (path.endsWith('/worker/workflow-tasks/poll') && response.ok) {
      const cloned = response.clone();
      const json = (await cloned.json()) as Record<string, unknown>;
      const task = json['task'] as Record<string, unknown> | null | undefined;
      if (task !== null && task !== undefined && typeof task === 'object') {
        const events = Array.isArray(task['history_events']) ? task['history_events'] : [];
        polls.push({
          stickyReplayMode: task['sticky_replay_mode'],
          historyAfter: task['history_after_sequence'],
          historyLast: task['history_last_sequence'],
          deliveredCount: events.length,
        });
      }
    }
    return response;
  };
}

describe('sticky execution against a real Native Server', { skip }, () => {
  test('hits sticky cache across several tasks with a suffix shorter than the history', async () => {
    const taskQueue = unique('ts-sticky-hit');
    const workflowId = unique('sticky-hit');
    const polls: ObservedPoll[] = [];
    const claims: Array<Record<string, unknown>> = [];

    await withWorker(
      {
        taskQueue,
        workflows: [multiStep],
        activities,
        stickyCacheSize: 50,
        fetch: observingFetch(polls, claims),
      },
      async () => {
        await registered(taskQueue);
        const runId = await start(workflowId, 'it.sticky.multi', taskQueue, ['r1']);
        const run = await closed(workflowId);
        assert.equal(run['status'], 'completed');
        assert.equal(run['output'], 'done:r1-a|done:r1-b|done:r1-c');
        assert.equal(eventTypes(await history(workflowId, runId)).at(-1), 'WorkflowCompleted');
      },
    );

    assert.ok(claims.length >= 2, `expected sticky_cache claims on open completions, got ${claims.length}`);
    const suffixHits = polls.filter(
      (poll) =>
        poll.stickyReplayMode === 'sticky_hit_expected' &&
        typeof poll.historyAfter === 'number' &&
        poll.historyAfter > 0 &&
        typeof poll.historyLast === 'number' &&
        poll.deliveredCount < poll.historyLast,
    );
    assert.ok(suffixHits.length >= 1, `expected at least one shorter history suffix hit, polls=${JSON.stringify(polls)}`);
  });

  test('forces cold replay after sticky TTL expires', async () => {
    const taskQueue = unique('ts-sticky-ttl');
    const workflowId = unique('sticky-ttl');
    const polls: ObservedPoll[] = [];
    const claims: Array<Record<string, unknown>> = [];

    await withWorker(
      {
        taskQueue,
        workflows: [signalGated],
        activities,
        stickyCacheSize: 50,
        stickyCacheTtlSeconds: 1,
        fetch: observingFetch(polls, claims),
      },
      async () => {
        await registered(taskQueue);
        const runId = await start(workflowId, 'it.sticky.gated', taskQueue, ['ttl']);
        // Wait for the first activity to complete and the workflow to open its signal wait.
        const deadline = Date.now() + 15_000;
        while (Date.now() < deadline) {
          const types = eventTypes(await history(workflowId, runId));
          if (types.includes('SignalWaitOpened')) {
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
        // Sleep past the 1-second sticky TTL so Native marks the next claim forced_cold_replay.
        await new Promise((resolve) => setTimeout(resolve, 1_500));
        await client().handle(workflowId, runId).signal(proceed, 'after-ttl');
        const run = await closed(workflowId);
        assert.equal(run['status'], 'completed');
        assert.equal(run['output'], 'done:ttl-1|done:ttl-after-ttl');
      },
    );

    assert.ok(
      polls.some((poll) => poll.stickyReplayMode === 'forced_cold_replay'),
      `expected a forced_cold_replay after TTL expiry, polls=${JSON.stringify(polls)}`,
    );
  });

  test('completes cleanly across a worker restart with a fresh cache', async () => {
    const taskQueue = unique('ts-sticky-restart');
    const workflowId = unique('sticky-restart');
    const firstPolls: ObservedPoll[] = [];
    const secondPolls: ObservedPoll[] = [];
    let runId = '';

    await withWorker(
      {
        taskQueue,
        workerId: unique('worker-a'),
        workflows: [signalGated],
        activities,
        stickyCacheSize: 50,
        fetch: observingFetch(firstPolls, []),
      },
      async () => {
        await registered(taskQueue);
        runId = await start(workflowId, 'it.sticky.gated', taskQueue, ['restart']);
        const deadline = Date.now() + 15_000;
        while (Date.now() < deadline) {
          const types = eventTypes(await history(workflowId, runId));
          if (types.includes('SignalWaitOpened')) {
            break;
          }
          await new Promise((resolve) => setTimeout(resolve, 100));
        }
      },
    );

    // Worker 1 stopped and cleared its cache; start worker 2 and deliver the signal.
    await withWorker(
      {
        taskQueue,
        workerId: unique('worker-b'),
        workflows: [signalGated],
        activities,
        stickyCacheSize: 50,
        fetch: observingFetch(secondPolls, []),
      },
      async () => {
        await registered(taskQueue);
        await client().handle(workflowId, runId).signal(proceed, 'resumed');
        const run = await closed(workflowId);
        assert.equal(run['status'], 'completed');
        assert.equal(run['output'], 'done:restart-1|done:restart-resumed');
      },
    );

    assert.ok(
      secondPolls.some((poll) => poll.stickyReplayMode === 'forced_cold_replay'),
      `expected worker-b claim to be forced_cold_replay, polls=${JSON.stringify(secondPolls)}`,
    );
  });

  test('an activity that finishes while a signal task runs leaves the run on the branch its history replays', async () => {
    const taskQueue = unique('ts-sticky-order');
    const flagged = defineWorkflow(
      'it.sticky.flagged',
      async (ctx) => {
        let flag = 'unset';
        ctx.setSignalHandler(proceed, (value) => {
          flag = value;
        });
        await ctx.activity(work, 'first');
        const branch = flag;
        return { branch, done: await ctx.activity(work, branch) };
      },
      { signals: [proceed] },
    );
    let finishFirst!: () => void;
    const mayFinish = new Promise<void>((resolve) => {
      finishFirst = resolve;
    });
    let recorded!: () => void;
    const firstRecorded = new Promise<void>((resolve) => {
      recorded = resolve;
    });
    let reports = 0;
    // Holds the signal task's report (it sends no command) until Native recorded the activity's outcome.
    const holding: typeof fetch = async (input, init) => {
      const path = new URL(String(input)).pathname;
      if (/\/workflow-tasks\/[^/]+\/(complete|fail)$/.test(path) && ++reports === 2) {
        finishFirst();
        await firstRecorded;
      }
      const answer = await fetch(input, init);
      if (/\/activity-tasks\/[^/]+\/complete$/.test(path)) {
        recorded();
      }
      return answer;
    };
    const slow = implementActivity(work, async (_ctx, label) => {
      if (label === 'first') {
        await mayFinish;
      }
      return `done:${label}`;
    });
    await withWorker({ taskQueue, workflows: [flagged], activities: [slow], fetch: holding }, async () => {
      await registered(taskQueue);
      const handle = await client().start(flagged, { workflowId: unique('sticky-order'), taskQueue, args: [] });
      await eventually(async () => (eventTypes(await history(handle.workflowId, handle.runId as string)).includes('ActivityStarted') ? true : undefined));
      await handle.signal(proceed, 'set');
      const result = await handle.result({ signal: AbortSignal.timeout(30_000) });
      const events = (await handle.history()) as unknown as HistoryEvent[];
      const types = events.map((event) => event.event_type);
      assert.ok(types.indexOf('ActivityCompleted') < types.indexOf('SignalApplied'), types.join(' '));
      // A run whose turns Native tracks replays with the turns of its export.
      const tracked = stagedPatches && (await enrollsTurns());
      const path = `/workflows/${segment(handle.workflowId)}/runs/${segment(handle.runId as string)}/history/export`;
      const exported = await control().request<Record<string, unknown>>('export history', path, { plane: 'control', query: tracked ? { schema_version: '3' } : {} });
      const turns = exported['workflow_task_turns'] as WorkflowTaskTurn[] | undefined;
      assert.equal(turns !== undefined, tracked);
      const replayed = await replay(flagged as unknown as WorkflowDefinition<readonly unknown[], unknown>, events, {
        decodePayload: (payload) => fromEnvelope(payload),
        ...(turns === undefined ? {} : { turns }),
      });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.outcome === 'completed' && replayed.result, result);
      assert.deepEqual(result, { branch: tracked ? 'set' : 'unset', done: `done:${result.branch}` });
    });
  });
});
