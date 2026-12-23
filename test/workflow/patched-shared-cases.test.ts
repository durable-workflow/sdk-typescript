// The cases of `patched` that every SDK runs. The fixture is a copy of
// conformance/versioning/patched-cases.json in durable-workflow/.github.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { defineWorkflow, WorkflowRun } from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';

interface Case {
  name: string;
  history: { type: string; recorded_at: string; payload: Record<string, unknown> }[];
  workflow: { patched?: string; deprecate_patch?: string; timer?: number }[];
  decisions: boolean[];
  commands: Record<string, unknown>[];
}

const { cases } = JSON.parse(readFileSync(new URL('./fixtures/shared/patched-cases.json', import.meta.url), 'utf8')) as { cases: Case[] };

describe('patched decides as in every other SDK', () => {
  for (const { name, history, workflow, decisions, commands } of cases) {
    test(name, async () => {
      const decided: boolean[] = [];
      const patched = defineWorkflow('test.patched.shared', async (ctx) => {
        let skip = false;
        for (const step of workflow) {
          if (step.patched !== undefined) {
            const active = await ctx.patched(step.patched);
            decided.push(active);
            skip = !active;
            continue;
          }
          if (step.deprecate_patch !== undefined) {
            await ctx.deprecatePatch(step.deprecate_patch);
          } else if (!skip) {
            await ctx.sleep(step.timer as number);
          }
          skip = false;
        }
      });
      const run = new WorkflowRun(patched, { capabilities: capabilities() });
      try {
        const { outcome, steps } = await run.activate(
          history.map(({ type, recorded_at, payload }, index) => ({ sequence: index + 1, id: `event-${index + 1}`, event_type: type, recorded_at, payload })),
        );
        assert.ok(!['refused', 'nondeterminism'].includes(outcome), outcome);
        const sent = steps.map((step) => (step.kind === 'command' ? (step.command as Record<string, unknown>) : { type: step.kind }));
        assert.equal(sent.length, commands.length);
        assert.deepEqual(sent.map((command, index) => Object.fromEntries(Object.keys(commands[index] as object).map((field) => [field, command[field]]))), commands);
        assert.deepEqual(decided, decisions);
      } finally {
        run.dispose();
      }
    });
  }
});
