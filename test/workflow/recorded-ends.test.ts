// How a replay test compares the end of the run (durable-workflow/sdk-python#786).
// The files are those of `conformance/recorded-ends` in durable-workflow/.github.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { ApplicationFailure, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
import { replay, type ReplayResult } from '../../src/testing/index.ts';

type End = (ctx: WorkflowContext) => Promise<string>;
type File = 'complete' | 'fail' | 'continue';

const recorded: Record<File, End> = {
  complete: async () => 'done',
  fail: async () => { throw new ApplicationFailure('another message', { type: 'Refused' }); },
  continue: async (ctx) => ctx.continueAsNew(['complete']),
};

function run(file: File, now: End = recorded[file]): Promise<ReplayResult> {
  const history = JSON.parse(readFileSync(new URL(`./fixtures/shared/recorded-ends/${file}.json`, import.meta.url), 'utf8')).replay_body;
  return replay(defineWorkflow('ends', async (ctx: WorkflowContext, _how: string) => now(ctx)), history);
}

const waits: End = async (ctx) => { await ctx.sleep(5_000); return 'done'; };
const declines: End = async () => { throw new ApplicationFailure('not today', { type: 'Declined' }); };

describe('A replay of a run that has ended', () => {
  for (const file of ['complete', 'fail', 'continue'] as const) {
    test(`${file}: the same end fits`, async () => {
      assert.notEqual((await run(file)).outcome, 'nondeterminism');
    });
  }

  for (const [file, what, now] of [
    ['complete', 'another result', async () => 'changed'],
    ['complete', 'a wait', waits],
    ['complete', 'a failure', recorded.fail],
    ['fail', 'another failure', declines],
    ['fail', 'a result', recorded.complete],
    ['fail', 'a wait', waits],
    ['continue', 'a result', recorded.complete],
    ['continue', 'a wait', waits],
  ] as const) {
    test(`${file}: ${what} is reported`, async () => {
      assert.equal((await run(file, now)).outcome, 'nondeterminism');
    });
  }

  for (const file of ['complete', 'fail', 'continue'] as const) {
    for (const [what, step] of [
      ['a wait for a condition that already holds', (ctx: WorkflowContext) => ctx.condition('ready', () => true)],
      ['a side effect', (ctx: WorkflowContext) => ctx.sideEffect(() => 1)],
      ['a search attribute', (ctx: WorkflowContext) => ctx.upsertSearchAttributes({ Stage: 'done' })],
    ] as const) {
      test(`${file}: ${what} before the same end is reported`, async () => {
        assert.equal((await run(file, async (ctx) => { await step(ctx); return recorded[file](ctx); })).outcome, 'nondeterminism');
      });
    }

    test(`${file}: a new patch takes the old code`, async () => {
      const now: End = async (ctx) => { if (await ctx.patched('later')) await ctx.sleep(5_000); return recorded[file](ctx); };
      assert.notEqual((await run(file, now)).outcome, 'nondeterminism');
    });
  }

  test('a result that the Server stores outside the history is named, and fits', async () => {
    const reference = { schema: 'durable-workflow.v2.runtime-external-payload-reference.v1', reference_id: `ep_${'0'.repeat(26)}`, codec: 'avro', size_bytes: 5, sha256: '0'.repeat(64) };
    const history = [
      { sequence: 1, id: 'started', event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, id: 'completed', event_type: 'WorkflowCompleted', payload: { output: { codec: 'avro', external_payload: reference } } },
    ];
    const { outcome, notCompared } = await replay(defineWorkflow('ends', async () => 'done'), history);
    assert.equal(outcome, 'completed');
    assert.match(notCompared.join(), /^the workflow's result: .*WorkflowCompleted payload/);
  });
});
