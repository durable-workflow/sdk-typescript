// An outcome recorded while a task delivers a cancellation at the same wait.
// Native lists the outcome first, but the workflow saw the cancellation. The
// histories were recorded on Native 3.73.0; under SDK 0.4.4 these runs stopped
// at their next cold replay.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type ActivationResult, fromEnvelope, type HistoryEvent, type Step, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { overtaken } from './fixtures/overtaken/workflows.ts';
import { options } from './support.ts';

interface Recorded {
  workflow_type: string;
  args: unknown[];
  status: string;
  history: HistoryEvent[];
}

function recorded(version: string): Recorded[] {
  return JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'overtaken', `sdk-${version}.json`), 'utf8')) as Recorded[];
}

async function activate(run: Recorded, history = run.history): Promise<ActivationResult> {
  const definition = overtaken.get(run.workflow_type) as WorkflowDefinition<readonly unknown[], unknown>;
  const activation = new WorkflowRun(definition, { ...options({ routes: stubRoutes(), input: run.args }), decodePayload: (payload) => fromEnvelope(payload) });
  try {
    return await activation.activate(history);
  } finally {
    activation.dispose();
  }
}

/** The history as Server nodes with other clocks would record it: every time in an event moves by up to an hour. */
function skewed(history: HistoryEvent[]): HistoryEvent[] {
  let hours = 1;
  return JSON.parse(
    JSON.stringify(history, (_key, value: unknown) => {
      if (typeof value !== 'string' || !/^\d{4}-\d\d-\d\dT[\d:.]+Z$/.test(value)) {
        return value;
      }
      hours = -hours;
      return new Date(Date.parse(value) + hours * 3_600_000).toISOString();
    }),
  ) as HistoryEvent[];
}

const kind = (step: Step): string => (step.kind === 'command' ? step.command.type : step.kind);

describe('A wait that settles while its cancellation is delivered', () => {
  for (const run of recorded('0.4.4').filter((candidate) => candidate.workflow_type === 'ov.flow')) {
    test(`SDK 0.4.4, ${run.args[0]}, ${run.args[1] === true ? 'scope' : 'run'}: the stopped run goes on with its cleanup`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result: ActivationResult = await activate(run, history);
        assert.ok(result.outcome !== 'nondeterminism', JSON.stringify(result));
        assert.deepEqual(result.steps.map(kind), ['schedule_activity'], 'the second cleanup step');
      }
    });
  }

  for (const run of recorded('0.4.5')) {
    test(`SDK 0.4.5, ${run.args[0]}, ${run.args[1] === true ? 'scope' : 'run'}: replays with nothing new`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result = await activate(run, history);
        assert.equal(result.outcome, 'completed', JSON.stringify(result));
        assert.deepEqual(result.steps, []);
      }
    });
  }
});

describe('A group that is cancelled after one member finished', () => {
  for (const run of recorded('0.4.4').filter((candidate) => candidate.workflow_type === 'ov.member')) {
    test(`replays with that member finished, ${run.args[0] === true ? 'scope' : 'run'}`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result = await activate(run, history);
        assert.equal(result.outcome, 'completed', JSON.stringify(result));
        assert.deepEqual(result.steps, []);
        // The workflow returns whether it saw the member finish.
        assert.equal((result as { result?: unknown }).result, true);
      }
    });
  }
});
