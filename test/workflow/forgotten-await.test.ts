// A step without `await` (https://github.com/durable-workflow/sdk-typescript/issues/187).
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';
import { inspect } from 'node:util';

import { type HistoryEvent, replay, WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { ApplicationFailure, defineActivity, defineWorkflow, type WorkflowContext } from '../../src/index.ts';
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
      assert.match(String(refused?.message), /without awaiting activity step.*forgotten-await\.test\.ts:17:7/);
      assert.deepEqual(results.at(-1)?.steps, []);
    });

    test(`before others, a step that failed or is still open gets one line in the log (${mode})`, async () => {
      const lines: string[] = [];
      const logger: WorkflowLogSink = { warn: (message) => lines.push(message) };
      const early = defineWorkflow('early', async (ctx) => {
        ctx.activity(step, 'fails');
        ctx.activity(step, 'fails').ignore();
        ctx.activity(step, 'completes');
        ctx.sleep(3);
        await ctx.activity(step, 'b');
        return 'done';
      }) as Definition;
      const { results } = await drive(early, [(history) => history.fail(1, 'broken').fail(2, 'broken').complete(3, 'A').complete(5, 'B')], options({ logger }), mode);
      assert.equal(results.at(-1)?.outcome, 'completed');
      assert.equal(lines.length, 2, lines.join('\n'));
      assert.match(String(lines[0]), /^the workflow ended without awaiting activity step \(called at .*forgotten-await\.test\.ts:\d+:\d+\)+, which had failed: broken\. Add the missing `await`, or call \.ignore\(\)/);
      assert.match(String(lines[1]), /^the workflow ended without awaiting a 3-second timer \(called at .*, which was still open and is cancelled\./);
    });
  }

  // What each workflow ends with in the test environment, where `bad` fails.
  const good = defineActivity<[unknown?], { items: string[] }>('good');
  const bad = defineActivity('bad', { retryPolicy: { maxAttempts: 1 } });
  type Shape = [name: string, run: (ctx: WorkflowContext) => Promise<unknown>, outcome: RegExp | string];
  const forgotten: Shape[] = [
    ['before continue-as-new', async (ctx) => { ctx.activity(good); return ctx.continueAsNew([]); }, /without awaiting activity good, so it would never run \(called at /],
    ['inside a scope', async (ctx) => { await ctx.cancellationScope(async (scope) => { scope.activity(good); }); return 'x'; }, /without awaiting activity good, so it would never run/],
    ['after an await', async (ctx) => { await ctx.sideEffect(() => 1); ctx.activity(good); return 'x'; }, /without awaiting activity good, so it would never run/],
    ['made into text', async (ctx) => { const name = ctx.activity(good); await ctx.activity(good, `Hello ${name}`); return 'x'; }, /used activity good as a value without awaiting it \(called at .*Add the missing `await`$/],
    ['made into text for a local activity', async (ctx) => { const name = ctx.activity(good); return ctx.localActivity(good, { to: [`${name}`] }); }, /used activity good as a value without awaiting it/],
    ['made into text for the result', async (ctx) => { const name = ctx.activity(good); await ctx.activity(good); return new Map([['to', `Hello ${name}`]]); }, /used activity good as a value without awaiting it/],
    ['given to another step', async (ctx) => { const first = ctx.activity(good); await ctx.activity(good, { first }); return 'x'; }, /\[0\]\.first: the workflow used activity good as a value without awaiting it \(called at /],
    ['given as the result', async (ctx) => { const first = ctx.activity(good); await ctx.activity(good); return { first }; }, /\.first: the workflow used activity good as a value without awaiting it \(called at /],
    ['whose result is read', async (ctx) => (ctx.activity(good) as unknown as { items: string[] }).items.length, /read "items" from activity good without awaiting it \(called at .*, and then failed: Cannot read properties of undefined \(reading 'length'\)/],
    ['whose result is destructured', async (ctx) => { const { items } = ctx.activity(good) as unknown as { items: string[] }; await ctx.sleep(1); return [...items]; }, /read "items" from activity good without awaiting it/],
    ['that is iterated', async (ctx) => [...(ctx.activity(good) as unknown as string[])], /read "Symbol\(Symbol\.iterator\)" from activity good/],
  ];
  const correct: Shape[] = [
    ['another step fails first', async (ctx) => { const first = ctx.activity(good); await ctx.activity(bad); return await first; }, /^WorkflowFailedError: .*declined/],
    ['its own check fails first', async (ctx) => { const first = ctx.activity(good); if (first !== null) throw new ApplicationFailure('no such order'); return await first; }, /^WorkflowFailedError: .*no such order/],
    ['its own TypeError comes first', async (ctx) => { const first = ctx.activity(good); (null as unknown as string[]).push('x'); return await first; }, /^WorkflowFailedError: .*null/],
    ['another failure is caught', async (ctx) => { const first = ctx.activity(good); try { await ctx.activity(bad); } catch { return 'partial'; } return await first; }, 'partial'],
    ['a failed local activity is caught', async (ctx) => { const first = ctx.activity(good); try { await ctx.localActivity(bad); } catch { return 'partial'; } return await first; }, 'partial'],
    ['a side effect decides', async (ctx) => { const first = ctx.activity(good); if (await ctx.sideEffect(() => true)) return 'skip'; return await first; }, 'skip'],
    ['a condition that already holds decides', async (ctx) => { const first = ctx.activity(good); await ctx.condition('ready', () => true); return first === null ? await first : 'skip'; }, 'skip'],
    ['a scope fails and is caught', async (ctx) => { try { await ctx.cancellationScope(async (scope) => { const first = scope.activity(good); if (first !== null) throw new Error('no'); return await first; }); } catch { return 'caught'; } return 'x'; }, 'caught'],
    ['a scope sent the step', async (ctx) => { ctx.activity(good); await ctx.cancellationScope(async (scope) => { await scope.sideEffect(() => 1); }); return 'x'; }, 'x'],
    ['a step was printed before its own TypeError', async (ctx) => {
      const first = ctx.activity(good);
      inspect(first);
      (null as unknown as string[]).push('x');
      return await first;
    }, /^WorkflowFailedError: .*null/],
    ['its own error names a step', async (ctx) => { throw new ApplicationFailure(`failed at ${ctx.activity(good)}`); }, /^WorkflowFailedError: .*failed at \[object DurablePromise\]/],
    ['a race has a loser', async (ctx) => (await ctx.race({ done: ctx.activity(good), late: ctx.sleep(60) })).key, 'done'],
    ['its scope is cancelled', async (ctx) => { await ctx.cancellationScope(async (scope) => { scope.activity(good); scope.cancel(); }); return 'x'; }, 'x'],
    ['a step is left out on purpose', async (ctx) => { ctx.activity(good).ignore(); return 'x'; }, 'x'],
    ['the failure of an earlier step is ignored', async (ctx) => { ctx.activity(bad).ignore(); await ctx.sleep(1); return 'x'; }, 'x'],
    ['an earlier step failed', async (ctx) => { ctx.activity(bad); await ctx.sleep(1); return 'x'; }, 'x'],
    ['a local activity failed', async (ctx) => { ctx.localActivity(bad); return 'x'; }, 'x'],
    ['the log names a step', async (ctx) => { const first = ctx.activity(good); ctx.logger.info(`started ${first}`); await ctx.sleep(1); return (await first).items[0]; }, 'a'],
    ['a group is left out on purpose', async (ctx) => { ctx.all([ctx.activity(good), ctx.activity(bad)]).ignore(); return 'x'; }, 'x'],
  ];
  for (const [title, shapes] of [['is an error', forgotten], ["isn't reported when", correct]] as const) {
    describe(title, () => {
      for (const [name, run, outcome] of shapes) {
        test(name, async () => {
          const env = new WorkflowTestEnvironment()
            .mockActivity(good, () => ({ items: ['a'] }))
            .mockActivity(bad, () => { throw new Error('declined'); });
          const handle = await env.start(defineWorkflow('shape', run)).catch((error: unknown) => ({ result: () => Promise.reject(error as Error) }));
          if (typeof outcome === 'string') {
            assert.equal(await handle.result(), outcome);
          } else {
            await assert.rejects(handle.result(), (error: unknown) => {
              assert.match(String(error), outcome);
              return true;
            });
          }
        });
      }
    });
  }

  test("a step's promise is an ordinary object otherwise", async () => {
    const env = new WorkflowTestEnvironment().mockActivity(good, () => ({ items: [] }));
    const handle = await env.start(defineWorkflow('object', async (ctx) => {
      const first = ctx.activity(good);
      assert.ok(first instanceof Object);
      assert.equal(JSON.stringify(first), '{}');
      assert.match(inspect(first), /^DurablePromise/);
      assert.equal('items' in first, false);
      await first;
      return `${first}`;
    }));
    assert.equal(await handle.result(), '[object DurablePromise]');
  });

  test('a run that recorded such a text goes on, warm and cold', async () => {
    const texts = defineWorkflow('texts', async (ctx) => {
      const name = ctx.activity(step, 'a');
      const text = `Hello ${name}`;
      await ctx.activity(step, 'b');
      return text;
    }) as Definition;
    for (const mode of ['warm', 'cold'] as const) {
      const { results } = await drive(texts, [(history) => history.complete(1, 'A').complete(2, 'B')], options(), mode);
      assert.equal(results.at(-1)?.outcome, 'completed', mode);
    }
  });

  test('a text that a task without steps made is judged alike, warm and cold', async () => {
    const texts = defineWorkflow('texts', async (ctx) => {
      const [name, second, third] = [ctx.activity(step, 'a'), ctx.activity(step, 'b'), ctx.activity(step, 'c')];
      await second;
      const text = `Hello ${name}`;
      await third;
      return ctx.activity(step, text);
    }) as Definition;
    for (const mode of ['warm', 'cold'] as const) {
      const { results } = await drive(texts, [(history) => history.complete(2, 'B'), (history) => history.complete(3, 'C'), (history) => history.complete(4, 'D')], options(), mode);
      assert.equal(results.at(-1)?.outcome, 'completed', mode);
    }
  });

  test('an application that formats stacks itself still gets the message', async () => {
    const format = Error.prepareStackTrace;
    Error.prepareStackTrace = (_error, sites) => sites;
    try {
      const { results } = await drive(last, [(history) => history.complete(1, 'A')], options(), 'warm');
      const end = results.at(-1);
      assert.match(String(end?.outcome === 'refused' ? end.refusal.message : end?.outcome), /without awaiting activity step, so it would never run\. Add/);
    } finally {
      Error.prepareStackTrace = format;
    }
  });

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
