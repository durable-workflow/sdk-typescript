// The async-ordering corpus scenarios run by the real worker against a real
// Native Server, with injected microtask noise in the workflow code. Each
// recorded history is then replayed offline under many random seeds: every
// replay must reach the same result without a nondeterminism error.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivityContext,
  ApplicationFailure,
  defineActivity,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
} from '../../src/index.ts';
import { prng } from '../corpus/harness.ts';
import { jitter, scenarioBody, workflowFor } from '../corpus/workflows.ts';
import { client, skip, unique, withWorker } from './support.ts';

const REPLAYS = 25;

type Behaviour = (ctx: ActivityContext, ...args: unknown[]) => Promise<unknown>;

const ok =
  (value: (...args: unknown[]) => unknown): Behaviour =>
  async (_ctx, ...args) =>
    value(...args);

const fails =
  (message: string): Behaviour =>
  async () => {
    throw ApplicationFailure.nonRetryable(message, 'CorpusFailure');
  };

/** Runs for `ms`, heartbeating so a cancellation reaches it, then returns or fails. */
const slow =
  (ms: number, outcome: Behaviour): Behaviour =>
  async (ctx, ...args) => {
    const until = Date.now() + ms;
    while (Date.now() < until) {
      await ctx.heartbeat();
      ctx.signal.throwIfAborted();
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    return outcome(ctx, ...args);
  };

const a = ok((n) => (n === undefined ? 'a' : `a:${String(n)}`));
const b = ok((s) => (s === undefined ? 'b' : `b:${String(s)}`));

interface Scenario {
  activities: Record<string, Behaviour>;
  result: unknown;
}

const scenarios: Record<string, Scenario> = {
  'sequential-await': { activities: { 'corpus.a': a, 'corpus.b': b }, result: ['a:1', 'b:a:1'] },
  'all-member-order': { activities: { 'corpus.a': a, 'corpus.b': b }, result: ['a', 'b'] },
  'all-failure-caught': {
    activities: { 'corpus.a': a, 'corpus.b': fails('b failed'), 'corpus.after-group': ok(() => 'after') },
    result: { failed: 'b failed', after: 'after' },
  },
  'all-settled-member-order': {
    activities: { 'corpus.a': a, 'corpus.b': fails('b failed') },
    result: [
      { status: 'fulfilled', value: 'a' },
      { status: 'rejected', reason: 'b failed' },
    ],
  },
  'all-cancel-remaining': {
    activities: { 'corpus.leading': slow(3000, ok(() => 'leading')), 'corpus.failing': fails('failing failed') },
    result: { failed: 'failing failed' },
  },
  'race-winner-cancels-loser': { activities: { 'corpus.work': ok(() => 'worked') }, result: { winner: 'work', value: 'worked' } },
  'race-failure-wins-finally': { activities: { 'corpus.work': fails('work failed') }, result: { caught: 'work failed' } },
  'any-failed-winner-awaits-remaining': { activities: { 'corpus.work': fails('work failed') }, result: { winner: 'fallback' } },
  'race-loser-fails-late': {
    activities: { 'corpus.work': slow(3000, fails('work failed late')), 'corpus.next': ok(() => 'next') },
    result: { winner: 'tick', next: 'next' },
  },
};

describe('async-ordering corpus through the real worker', { skip }, () => {
  for (const [id, scenario] of Object.entries(scenarios)) {
    test(id, async () => {
      const type = `it.corpus.${id}`;
      const taskQueue = unique(`ts-it-corpus-${id}`);
      const live = workflowFor(type, scenarioBody(id), jitter(prng(id.length * 7919)));
      const activities = Object.entries(scenario.activities).map(([name, behaviour]) =>
        implementActivity(defineActivity<unknown[], unknown>(name), behaviour),
      );
      const events = await withWorker({ taskQueue, workflows: [live], activities }, async () => {
        const handle = await client().start(type, { workflowId: unique(id), taskQueue });
        assert.deepEqual(await handle.result(), scenario.result);
        return (await handle.history()) as unknown as HistoryEvent[];
      });
      for (let seed = 1; seed <= REPLAYS; seed++) {
        const random = prng(seed * 104729 + id.length);
        const definition = workflowFor(type, scenarioBody(id), jitter(random));
        const result = await replay(definition, events, { decodePayload: (payload) => fromEnvelope(payload), chaos: { random } });
        assert.equal(result.outcome, 'completed', `seed ${seed}: ${JSON.stringify(result)}`);
        assert.deepEqual(result.outcome === 'completed' ? result.result : null, scenario.result, `seed ${seed}`);
        assert.deepEqual(result.steps, [], `seed ${seed}`);
      }
    });
  }

  test('race-two-activities-refused: the worker refuses the shape and sends nothing', async () => {
    const id = 'race-two-activities-refused';
    const type = `it.corpus.${id}`;
    const taskQueue = unique('ts-it-corpus-refused');
    const failures: string[] = [];
    const observe: typeof fetch = async (input, init) => {
      const url = String(input);
      if (url.includes('/worker/workflow-tasks/') && url.endsWith('/fail') && typeof init?.body === 'string') {
        failures.push(String((JSON.parse(init.body) as { failure?: { type?: string } }).failure?.type));
      }
      return fetch(input, init);
    };
    await withWorker({ taskQueue, workflows: [workflowFor(type, scenarioBody(id), jitter())], fetch: observe }, async () => {
      const handle = await client().start(type, { workflowId: unique(id), taskQueue });
      const deadline = Date.now() + 15_000;
      while (failures.length === 0 && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      assert.equal(failures[0], 'WorkflowRefusal:unsupported_selection_shape');
      const types = (await handle.history()).map((event) => event.event_type);
      assert.ok(!types.includes('ActivityScheduled'), 'nothing was scheduled');
      await handle.terminate('refused shape');
    });
  });
});
