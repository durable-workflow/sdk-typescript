// Runs that the Server closed by itself: terminated, cancelled at once, timed
// out, or past their cleanup deadline. A query still replays them, and finds the
// workflow where it was. Closing cancels what is open, which no code observed.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineActivity, defineQuery, defineWorkflow, fromEnvelope, type HistoryEvent, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { options } from './support.ts';

const state = defineQuery<[], string>('state');
const slow = defineActivity<[], void>('cl.slow');
const kid = defineWorkflow('cl.kid', async (ctx) => {
  await ctx.sleep(600);
});
const flow = defineWorkflow(
  'cl.flow',
  async (ctx) => {
    let at = 'waiting';
    ctx.setQueryHandler(state, () => at);
    try {
      await ctx.all([ctx.activity(slow), ctx.sleep(600)]);
      at = 'done';
    } catch {
      at = 'cleaning';
      await ctx.sleep(600);
      at = 'cleaned';
    }
  },
  { queries: [state] },
);
const parent = defineWorkflow(
  'cl.parent',
  async (ctx) => {
    let at = 'waiting';
    ctx.setQueryHandler(state, () => at);
    try {
      await ctx.child(kid);
      at = 'done';
    } catch {
      at = 'caught';
      await ctx.sleep(600);
    }
  },
  { queries: [state] },
);
const definitions = new Map([flow, parent].map((definition) => [definition.name, definition as WorkflowDefinition<readonly unknown[], unknown>]));

const recorded = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'closed-runs', 'native-3.73.0.json'), 'utf8')) as Array<{
  end: string;
  workflow_type: string;
  history: HistoryEvent[];
}>;

async function asked(workflowType: string, history: HistoryEvent[]): Promise<unknown> {
  const definition = definitions.get(workflowType) as WorkflowDefinition<readonly unknown[], unknown>;
  const run = new WorkflowRun(definition, { ...options({ routes: stubRoutes() }), decodePayload: (payload) => fromEnvelope(payload) });
  try {
    const result = await run.activate(history);
    assert.equal(result.outcome, 'open', JSON.stringify(result));
    assert.deepEqual(result.steps, []);
    const answer = run.query('state', []);
    return answer.found ? answer.value : 'no handler';
  } finally {
    run.dispose();
  }
}

describe('A query on a run the Server closed', () => {
  for (const { end, workflow_type, history } of recorded) {
    test(`${end}: finds the workflow where it was`, async () => {
      assert.equal(await asked(workflow_type, history), end === 'deadline' ? 'cleaning' : 'waiting');
    });
  }

  test('ignores what is recorded after the close', async () => {
    const run = recorded.find(({ end }) => end === 'terminate') as (typeof recorded)[number];
    const history = ['ArchiveRequested', 'WorkflowArchived'].reduce<HistoryEvent[]>((events, event_type) => [...events, { sequence: events.length + 1, event_type, payload: {} }], run.history);
    assert.equal(await asked(run.workflow_type, history), 'waiting');
  });

  for (const word of ['cleanup_timed_out', 'invented']) {
    test(`finds the workflow where it was if the run closed as ${word}`, async () => {
      const run = structuredClone(recorded.find(({ end }) => end === 'deadline')) as (typeof recorded)[number];
      const close = run.history.at(-1) as HistoryEvent;
      close.payload['closed_reason'] = word;
      if (word === 'invented') {
        (close.payload['cancellation_cleanup'] as Record<string, unknown>)['outcome'] = word;
      }
      assert.equal(await asked(run.workflow_type, run.history), 'cleaning');
    });
  }
});
