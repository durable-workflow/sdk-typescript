// Native holds the delivery of a run's cancellation until an activity or a
// child with the policy `wait_cancellation_completed` has stopped. The workflow
// sees the cancellation at that wait. SDK 0.4.8 and earlier went on with the
// outcome instead, so the next step was cancelled: a plain cleanup never ran.
// The histories were recorded on Native 3.74.0, without the activities' heartbeats.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type ActivationResult, fromEnvelope, type HistoryEvent, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { held } from './fixtures/held-deliveries/workflows.ts';
import { options } from './support.ts';

interface Recorded {
  args: [string, string];
  history: HistoryEvent[];
}

const recorded = (version: string): Recorded[] => JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'held-deliveries', `sdk-${version}.json`), 'utf8')) as Recorded[];

async function activate({ args, history }: Recorded, length = history.length): Promise<ActivationResult> {
  const run = new WorkflowRun(held as unknown as WorkflowDefinition<readonly unknown[], unknown>, { ...options({ routes: stubRoutes(), input: args }), decodePayload: (payload) => fromEnvelope(payload) });
  try {
    return await run.activate(history.slice(0, length));
  } finally {
    run.dispose();
  }
}

/** The routes and commands of a task, with their sequence. */
const steps = (result: ActivationResult): string[] => result.steps.map((step) => `${step.kind === 'route' ? step.route : step.kind === 'command' ? step.command.type : 'other'} ${'sequence' in step ? step.sequence : ''}`);

describe('A run cancelled at a wait whose work has to stop first', () => {
  for (const version of ['0.4.8', '0.4.9']) {
    for (const run of recorded(version)) {
      test(`SDK ${version}, ${run.args.join(', ')}: every part of the history replays`, async () => {
        for (let length = 2; length < run.history.length; length++) {
          const result = await activate(run, length);
          assert.ok(result.outcome === 'open' || result.outcome === 'failed', `after ${run.history[length - 1]?.event_type}: ${JSON.stringify(result)}`);
        }
        const last = await activate(run);
        assert.equal(last.outcome, 'failed', JSON.stringify(last));
        assert.deepEqual(last.steps, []);
      });
    }
  }

  for (const run of recorded('0.4.8')) {
    const [kind, cleanUp] = run.args;
    test(`${kind}, ${cleanUp}: a run that 0.4.8 left there gets the cancellation at the wait`, async () => {
      const stopped = run.history.findLastIndex(({ event_type }) => ['ActivityCancellationAcknowledged', 'ChildRunCancelled'].includes(event_type));
      const result = await activate(run, stopped + 1);
      const at = { activity: [1, 2], child: [1, 2], group: [1, 4], race: [3, 4] }[kind] as [number, number];
      assert.deepEqual(steps(result), [`deliver-cancellation ${at[0]}`, `schedule_activity ${at[1]}`]);
    });
  }

  test('an activity that is cancelled for another reason ends its wait', async () => {
    const [run] = recorded('0.4.8') as [Recorded];
    const history = run.history
      .slice(0, run.history.findIndex(({ event_type }) => event_type === 'ActivityCancelled') + 1)
      .filter(({ event_type }) => event_type !== 'CooperativeCancellationRequested')
      .map((event, index) => ({ ...event, sequence: index + 1 }));
    const result = await activate({ args: ['activity', 'saga'], history });
    assert.deepEqual(steps(result), ['schedule_activity 2']);
  });
});
