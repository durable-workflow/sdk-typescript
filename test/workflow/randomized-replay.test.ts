// Phase 1 criterion: deterministic command ordering across 1,000 randomized
// replays of the async-ordering corpus.
//
// Each replay of a scenario draws, from a seeded PRNG:
// - the task cut points: a random subset of the corpus turns;
// - for each later cut, whether the run stays warm (sticky) or is replayed
//   cold from the history prefix;
// - the engine's interleavings: macrotask turns per quiescence wait,
//   unrelated microtask chains during it, and microtask hops before each
//   history event;
// - the workflow's own non-durable awaits: extra hops at statement
//   boundaries, and the depth of every helper a member branch awaits before
//   its durable call.
// Every task must send exactly the corpus steps for its turn. The cold replay
// of the whole history and every upgrade translation run under the same
// randomness. DW_REPLAY_ITERATIONS and DW_REPLAY_SEED reproduce a run.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  assertColdReplay,
  assertUpgrade,
  corpus,
  jitter,
  prng,
  randomPlan,
  runPlan,
  scenarioBody,
  upgradeVariants,
} from '../corpus/harness.ts';

const ITERATIONS = Number(process.env['DW_REPLAY_ITERATIONS'] ?? 1000);
const SEED = Number(process.env['DW_REPLAY_SEED'] ?? 0x763);

for (const [index, scenario] of corpus.scenarios.entries()) {
  test(`${scenario.id}: ${ITERATIONS} randomized replays send the corpus steps`, async (t) => {
    const body = scenarioBody(scenario.id);
    const plans = new Set<string>();
    let tasks = 0;
    let warm = 0;
    let upgrades = 0;
    for (let iteration = 0; iteration < ITERATIONS; iteration++) {
      const seed = SEED + iteration * 7919 + index;
      const random = prng(seed);
      const context = `${scenario.id} seed ${seed}`;
      const plan = randomPlan(scenario, random);
      plans.add(plan.turns.map((turn, cut) => `${turn}${cut > 0 && plan.warm[cut] ? 'w' : 'c'}`).join(','));
      await runPlan(scenario, body, plan, random, context);
      tasks += plan.turns.length;
      warm += plan.warm.filter((keep, cut) => cut > 0 && keep).length;
      await assertColdReplay(scenario, body, jitter(random), random);
      for (const variant of upgradeVariants(scenario.id, random)) {
        assert.equal(await assertUpgrade(scenario, variant, random, `${context} upgrade`), variant.expect);
        upgrades++;
      }
    }
    t.diagnostic(
      `replays=${ITERATIONS} tasks=${tasks} warm_tasks=${warm} cold_replays=${ITERATIONS} distinct_cut_plans=${plans.size} upgrade_replays=${upgrades} seed=${SEED}`,
    );
  });
}
