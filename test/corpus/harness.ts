// Drives corpus scenarios through the replay engine: single turns, cold and
// warm task sequences, randomized cuts and interleavings, and upgrades.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import {
  type ActivationResult,
  type HistoryEvent,
  type ServerCapabilities,
  type Step,
  WorkflowRun,
  type WorkflowTaskRoutes,
} from '../../src/index.ts';
import { jitter, scenarioBody, upgradeVariants, workflowFor, type Jitter } from './workflows.ts';

export interface Turn {
  history_through: number;
  steps: Step[];
}

export interface Scenario {
  id: string;
  workflow: { type: string; input: unknown[] };
  native_admission: 'admitted' | 'refused';
  history: HistoryEvent[];
  turns: Turn[];
  expected: {
    outcome: 'completed' | 'refused';
    result?: unknown;
    refusal?: { kind: string; before_steps: boolean; capability?: string };
  };
  upgrade?: {
    acceptable: Array<'same_steps' | 'replay_refused'>;
    refusal?: { kind: string; at_sequence: number; recorded_event_type: string };
  };
}

export interface Corpus {
  schema: string;
  minimum_worker_protocol_version: string;
  selection_member_pairs: Array<[string, string]>;
  scenarios: Scenario[];
}

export const corpus: Corpus = JSON.parse(
  readFileSync(join(import.meta.dirname, '..', '..', 'fixtures', 'async-ordering', 'scenarios-v1.json'), 'utf8'),
);

export function capabilities(): ServerCapabilities {
  return {
    selection_member_pairs: corpus.selection_member_pairs,
    memo_upserts: true,
    search_attribute_upserts: true,
    cancellation_scopes: {
      supported: true,
      member_kinds: ['activity', 'timer', 'child_workflow', 'local_activity', 'signal_wait', 'condition_wait'],
      delivery_call_kinds: ['activity', 'local_activity', 'timer', 'condition', 'signal', 'child', 'parallel', 'selection_handle'],
    },
  };
}

/** Routes a stub Server answers with the corpus's deterministic placeholders. */
export function stubRoutes(): WorkflowTaskRoutes & { opened: number; delivered: number; checkpoints: number; runDeliveries: number } {
  const routes = {
    opened: 0,
    delivered: 0,
    checkpoints: 0,
    runDeliveries: 0,
    openScope() {
      routes.opened++;
      return { scope_id: `scope-${routes.opened}` };
    },
    checkpoint() {
      routes.checkpoints++;
    },
    deliverScope() {
      routes.delivered++;
    },
    deliverRunCancellation() {
      routes.runDeliveries++;
      return { delivered: true };
    },
  };
  return routes;
}

/** A small seeded PRNG (mulberry32), so every randomized replay can be reproduced. */
export function prng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export type Body = ReturnType<typeof scenarioBody>;

export function newRun(scenario: Scenario, body: Body, j: Jitter, random?: () => number): WorkflowRun {
  const options = {
    input: scenario.workflow.input,
    capabilities: capabilities(),
    routes: stubRoutes(),
    ...(random === undefined ? {} : { chaos: { random } }),
  };
  return new WorkflowRun(workflowFor(scenario.workflow.type, body, j), options);
}

export function prefix(scenario: Scenario, through: number): HistoryEvent[] {
  return scenario.history.slice(0, through);
}

/** Checks one turn's result against the corpus. */
export function assertTurn(scenario: Scenario, turn: Turn, result: ActivationResult, context: string): void {
  const last = turn === scenario.turns[scenario.turns.length - 1];
  if (scenario.expected.outcome === 'refused') {
    assert.equal(result.outcome, 'refused', `${context}: expected a refusal, got ${JSON.stringify(result)}`);
    if (result.outcome === 'refused') {
      const expected = scenario.expected.refusal as { kind: string; before_steps: boolean; capability?: string };
      assert.equal(result.refusal.kind, expected.kind, context);
      assert.equal(result.refusal.before_steps, expected.before_steps, context);
      assert.equal(result.refusal.capability, expected.capability, context);
    }
    assert.deepEqual(result.steps, [], context);
    return;
  }
  assert.deepEqual(result.steps, turn.steps, `${context}: steps differ`);
  if (last) {
    assert.equal(result.outcome, 'completed', `${context}: expected completion`);
    if (result.outcome === 'completed') {
      assert.deepEqual(result.result, scenario.expected.result, `${context}: result differs`);
    }
  } else {
    assert.equal(result.outcome, 'open', `${context}: expected the run to stay open, got ${result.outcome}`);
  }
}

/** A cold replay of the complete history: no steps, and the expected outcome. */
export async function assertColdReplay(scenario: Scenario, body: Body, j: Jitter, random?: () => number): Promise<void> {
  const run = newRun(scenario, body, j, random);
  try {
    const result = await run.activate(scenario.history);
    if (scenario.expected.outcome === 'refused') {
      assertTurn(scenario, scenario.turns[0] as Turn, result, `${scenario.id} cold replay`);
      return;
    }
    assert.deepEqual(result.steps, [], `${scenario.id} cold replay sent steps`);
    assert.equal(result.outcome, 'completed');
    if (result.outcome === 'completed') {
      assert.deepEqual(result.result, scenario.expected.result);
    }
    assert.equal(run.closed, true, `${scenario.id} cold replay did not match the terminal event`);
  } finally {
    run.dispose();
  }
}

export interface CutPlan {
  /** Indexes into scenario.turns, ascending. */
  turns: number[];
  /** For each cut after the first, whether the run is kept warm (sticky) or replayed cold. */
  warm: boolean[];
}

/** Processes a task sequence that cuts at the planned turns. Returns the steps of each task. */
export async function runPlan(
  scenario: Scenario,
  body: Body,
  plan: CutPlan,
  random: (() => number) | undefined,
  context: string,
): Promise<Step[][]> {
  const j = jitter(random);
  let run: WorkflowRun | null = null;
  const sent: Step[][] = [];
  try {
    for (let index = 0; index < plan.turns.length; index++) {
      const turn = scenario.turns[plan.turns[index] as number] as Turn;
      if (run === null || index === 0 || !plan.warm[index]) {
        run?.dispose();
        run = newRun(scenario, body, j, random);
      }
      const result = await run.activate(prefix(scenario, turn.history_through));
      assertTurn(scenario, turn, result, `${context} turn@${turn.history_through} (${index > 0 && plan.warm[index] ? 'warm' : 'cold'})`);
      sent.push(result.steps);
    }
  } finally {
    run?.dispose();
  }
  return sent;
}

export function randomPlan(scenario: Scenario, random: () => number): CutPlan {
  const turns = scenario.turns.map((_, index) => index).filter(() => random() < 0.6);
  if (turns.length === 0) {
    turns.push(Math.floor(random() * scenario.turns.length));
  }
  return { turns, warm: turns.map(() => random() < 0.5) };
}

/** Checks an upgrade translation against the recorded history. */
export async function assertUpgrade(
  scenario: Scenario,
  variant: ReturnType<typeof upgradeVariants>[number],
  random: (() => number) | undefined,
  context: string,
): Promise<'same_steps' | 'replay_refused'> {
  const upgrade = scenario.upgrade;
  assert.ok(upgrade !== undefined);
  assert.ok(upgrade.acceptable.includes(variant.expect), `${context}: ${variant.expect} is not acceptable`);
  const j = jitter(random);
  if (variant.expect === 'same_steps') {
    // Every turn sends the original steps, cold and warm, and a cold replay completes.
    await runPlan(scenario, variant.body, { turns: scenario.turns.map((_, index) => index), warm: scenario.turns.map(() => true) }, random, `${context} warm`);
    await runPlan(scenario, variant.body, { turns: scenario.turns.map((_, index) => index), warm: scenario.turns.map(() => false) }, random, `${context} cold`);
    await assertColdReplay(scenario, variant.body, j, random);
    return 'same_steps';
  }
  const refusal = upgrade.refusal as { at_sequence: number; recorded_event_type: string };
  const recordedAt = scenario.history.findIndex(
    (event) => event.event_type === refusal.recorded_event_type && event.payload['sequence'] === refusal.at_sequence,
  );
  assert.ok(recordedAt > 0, `${context}: the refusal names no recorded event`);
  // Every task whose history holds the recorded step, and the cold replay, refuses at it.
  const throughs = [...scenario.turns.map((turn) => turn.history_through), scenario.history.length].filter(
    (through) => through > recordedAt,
  );
  assert.ok(throughs.length > 0);
  for (const through of throughs) {
    const run = newRun(scenario, variant.body, j, random);
    try {
      const result = await run.activate(prefix(scenario, through));
      assert.equal(result.outcome, 'nondeterminism', `${context} @${through}: ${JSON.stringify(result)}`);
      assert.deepEqual(result.steps, []);
      if (result.outcome === 'nondeterminism') {
        assert.equal(result.nondeterminism.at_sequence, refusal.at_sequence, `${context} @${through}`);
        assert.equal(result.nondeterminism.recorded_event_type, refusal.recorded_event_type, `${context} @${through}`);
      }
      assert.equal(run.closed, false, 'a refused replay leaves the run open');
    } finally {
      run.dispose();
    }
  }
  return 'replay_refused';
}

export { jitter, scenarioBody, upgradeVariants };
