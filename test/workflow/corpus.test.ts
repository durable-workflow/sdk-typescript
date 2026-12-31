// Every replay check of the async-ordering corpus: each turn from a cold
// start, the full task sequence warm and cold, the cold replay of the whole
// history, and each upgrade.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  assertColdReplay,
  assertTurn,
  assertUpgrade,
  completed,
  corpus,
  jitter,
  newRun,
  prefix,
  runPlan,
  scenarioBody,
  upgradeVariants,
} from '../corpus/harness.ts';
import { scenarioIds } from '../corpus/workflows.ts';

test('the vendored corpus is version 1 and every scenario has a TypeScript workflow', () => {
  assert.equal(corpus.schema, 'durable-workflow.async-ordering-corpus/v1');
  assert.equal(corpus.minimum_worker_protocol_version, '1.20');
  assert.deepEqual(corpus.scenarios.map((scenario) => scenario.id).sort(), [...scenarioIds].sort());
});

for (const scenario of corpus.scenarios) {
  describe(scenario.id, () => {
    const body = scenarioBody(scenario.id);

    for (const turn of scenario.turns) {
      test(`turn after history ${turn.history_through} sends exactly its steps`, async () => {
        const run = newRun(scenario, body, jitter());
        try {
          assertTurn(scenario, turn, await run.activate(prefix(scenario, turn.history_through)), scenario.id);
        } finally {
          run.dispose();
        }
      });
    }

    test('the task sequence kept warm concatenates to the full step sequence', async () => {
      const all = scenario.turns.map((_, index) => index);
      const sent = await runPlan(scenario, body, { turns: all, warm: all.map(() => true) }, undefined, scenario.id);
      assert.deepEqual(sent.flat(), scenario.turns.flatMap(completed));
    });

    test('a cold replay of the whole history sends no steps and gives the expected outcome', async () => {
      await assertColdReplay(scenario, body, jitter());
    });

    for (const variant of upgradeVariants(scenario.id)) {
      test(`upgrade (${variant.name}) gives ${variant.expect}`, async () => {
        assert.equal(await assertUpgrade(scenario, variant, undefined, `${scenario.id} upgrade`), variant.expect);
      });
    }
  });
}
