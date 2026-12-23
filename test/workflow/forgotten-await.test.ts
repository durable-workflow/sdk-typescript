// A step without `await` (https://github.com/durable-workflow/sdk-typescript/issues/187).
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { type HistoryEvent, replay } from '../../src/testing/index.ts';
import { defineActivity, defineWorkflow } from '../../src/workflow/index.ts';
import type { WorkflowLogSink } from '../../src/workflow/engine.ts';
import { drive, options } from './support.ts';

const step = defineActivity<[string], string>('step');
type Definition = Parameters<typeof drive>[0];

const last = defineWorkflow('last', async (ctx) => {
  await ctx.activity(step, 'a');
  ctx.activity(step, 'b');
  ctx.sleep(3);
  return 'done';
}) as Definition;

describe('a step without await', () => {
  for (const mode of ['warm', 'cold'] as const) {
    test(`as the last one, it refuses to complete the workflow (${mode})`, async () => {
      const { results } = await drive(last, [(history) => history.complete(1, 'A')], options(), mode);
      const end = results.at(-1);
      const refused = end?.outcome === 'refused' ? end.refusal : undefined;
      assert.equal(refused?.kind, 'step_never_awaited');
      assert.match(String(refused?.message), /without awaiting activity step.*forgotten-await\.test\.ts:16:7/);
      assert.deepEqual(results.at(-1)?.steps, []);
    });

    test(`before others, it logs once what was lost (${mode})`, async () => {
      const lines: string[] = [];
      const logger: WorkflowLogSink = { warn: (message) => lines.push(message) };
      const early = defineWorkflow('early', async (ctx) => {
        ctx.activity(step, 'fails');
        ctx.activity(step, 'completes');
        ctx.sleep(3);
        await ctx.activity(step, 'b');
        return 'done';
      }) as Definition;
      const { results } = await drive(early, [(history) => history.fail(1, 'broken').complete(2, 'A').complete(4, 'B')], options({ logger }), mode);
      assert.equal(results.at(-1)?.outcome, 'completed');
      assert.deepEqual(lines, [
        'the workflow completed without awaiting activity step, which had failed: broken',
        'the workflow completed without awaiting a 3-second timer, which was still open and is cancelled',
      ]);
    });
  }

  test('runs that SDK 0.5.8 completed still replay', async () => {
    const recorded = JSON.parse(readFileSync(new URL('fixtures/forgotten-await/sdk-0.5.8.json', import.meta.url), 'utf8')) as Record<string, HistoryEvent[]>;
    const only = defineWorkflow('only', async (ctx) => {
      ctx.activity(step, 'only');
      return 'done';
    });
    for (const [definition, history] of [
      [only, recorded['only']],
      [last, recorded['last']],
    ] as const) {
      const result = await replay(definition as Definition, history as HistoryEvent[]);
      assert.equal(result.outcome, 'completed', JSON.stringify(result));
    }
  });
});
