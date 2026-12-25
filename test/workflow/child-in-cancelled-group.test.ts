// The run is cancelled at `ctx.all`, with a child behind another member. The
// Server then lists the request to cancel the child between that member's end
// and the delivery. A replay has to take all of them for one cancellation.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type DurablePromise, defineActivity, defineWorkflow, fromEnvelope, type HistoryEvent, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { options } from './support.ts';

const slow = defineActivity('g.slow', { startToCloseTimeout: 60, heartbeatTimeout: 20 });
const clean = defineActivity('g.clean');
const kid = defineWorkflow('g.kid', async (ctx) => void (await ctx.sleep(600)));

const flow = (members: readonly string[]) =>
  defineWorkflow('g.flow', async (ctx) => {
    const start: Record<string, () => DurablePromise<unknown>> = {
      activity: () => ctx.activity(slow),
      child: () => ctx.child(kid, { cancellationPolicy: 'try_cancel' }),
      timer: () => ctx.sleep(500),
    };
    try {
      await ctx.all(members.map((member) => (start[member] as () => DurablePromise<unknown>)()));
    } catch (error) {
      await ctx.activity(clean);
      await ctx.sleep(1);
      await ctx.activity(clean);
      throw error;
    }
  });

interface Recording {
  readonly server: string;
  readonly sdk: string;
  readonly runs: ReadonlyArray<{ readonly members: readonly string[]; readonly history: HistoryEvent[] }>;
}
const recording = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'recorded', 'child-in-cancelled-group.json'), 'utf8')) as Recording;

describe(`A run cancelled at a group with a child, recorded with SDK ${recording.sdk} on Server ${recording.server}`, () => {
  for (const { members, history } of recording.runs) {
    test(`${members.join(', ')}: every point of the run replays`, async () => {
      const definition = flow(members);
      const started = history.findIndex((event) => event.event_type === 'WorkflowStarted') + 1;
      for (let length = started; length <= history.length; length++) {
        const run = new WorkflowRun(definition, { ...options({ routes: stubRoutes() }), decodePayload: (payload) => fromEnvelope(payload) });
        try {
          const result = await run.activate(structuredClone(history.slice(0, length)));
          assert.ok(['open', 'failed', 'cancelled'].includes(result.outcome), `after ${String(length)} events: ${JSON.stringify(result)}`);
        } finally {
          run.dispose();
        }
      }
    });
  }
});
