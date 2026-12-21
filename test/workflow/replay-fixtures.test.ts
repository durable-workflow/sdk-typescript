// Replays the histories recorded on a real Native Server under
// fixtures/replay, cold and offline: each run must reach its recorded
// outcome with no new steps, and the replay-aware logger must stay silent.

import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { fromEnvelope, type HistoryEvent, replay, type WorkflowDefinition } from '../../src/index.ts';
import * as workflows from './fixtures/replay/workflows.ts';

interface Fixture {
  description: string;
  workflow_type: string;
  workflow_id: string;
  /** The staged patches the recording worker declared. */
  staged_patch_ids?: string[];
  runs: Array<{ run_id: string; input: unknown[]; outcome: 'completed' | 'continued' | 'failed'; history: HistoryEvent[] }>;
  result: unknown;
}

const directory = join(import.meta.dirname, 'fixtures', 'replay');
const definitions = new Map<string, WorkflowDefinition<readonly unknown[], unknown>>();
for (const value of Object.values(workflows)) {
  if (typeof value !== 'string' && value.kind === 'workflow') {
    definitions.set(value.name, value as unknown as WorkflowDefinition<readonly unknown[], unknown>);
  }
}

describe('recorded Native histories replay offline', () => {
  for (const file of readdirSync(directory).filter((name) => name.endsWith('.json')).sort()) {
    const fixture = JSON.parse(readFileSync(join(directory, file), 'utf8')) as Fixture;
    test(`${file}: ${fixture.description}`, async () => {
      const definition = definitions.get(fixture.workflow_type);
      assert.ok(definition !== undefined, `no workflow ${fixture.workflow_type} in fixtures/replay/workflows.ts`);
      for (const [index, run] of fixture.runs.entries()) {
        const records: string[] = [];
        const replayed = await replay(definition, run.history, {
          input: run.input,
          ...(fixture.staged_patch_ids === undefined ? {} : { stagedPatchIds: fixture.staged_patch_ids }),
          decodePayload: (payload) => fromEnvelope(payload),
          logger: { debug: (m) => records.push(m), info: (m) => records.push(m), warn: (m) => records.push(m), error: (m) => records.push(m) },
        });
        assert.equal(replayed.outcome, run.outcome, `${run.run_id}: ${JSON.stringify(replayed)}`);
        assert.deepEqual(replayed.steps, [], run.run_id);
        assert.deepEqual(records, [], run.run_id);
        if (index === fixture.runs.length - 1 && replayed.outcome === 'completed') {
          assert.deepEqual(replayed.result, fixture.result);
        }
      }
    });
  }
});
