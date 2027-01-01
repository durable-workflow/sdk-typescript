// Side effects, memos, search attributes and versions are recorded by the task in which
// the workflow reaches them, also when it then only waits for something that is already open.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, replay, type WorkflowContext, type WorkflowDefinition } from '../../src/index.ts';
import { drive, type History, options } from './support.ts';

const work = defineActivity<[], string>('test.work');
const go = defineSignal<[]>('test.go');
const asked = defineSignal<[]>('test.asked');
const look = defineSignal<[]>('test.look');
const child = defineWorkflow('test.child', async () => 'done');

const waits: Record<string, { begin: (ctx: WorkflowContext, isOn: () => boolean) => Promise<unknown>; end: (h: History) => unknown }> = {
  'an activity': { begin: (ctx) => ctx.activity(work), end: (h) => h.complete(1, 'done') },
  'a timer': { begin: (ctx) => ctx.sleep(600), end: (h) => h.fire(1) },
  'a child': { begin: (ctx) => ctx.child(child), end: (h) => h.childCompleted(1, 'done') },
  'a condition': { begin: (ctx, isOn) => ctx.condition('on', isOn), end: (h) => h.signal('test.go') },
  'a signal': { begin: (ctx) => ctx.waitForSignal(asked), end: (h) => h.signal('test.asked') },
  'a group': { begin: (ctx) => ctx.all([ctx.activity(work)]), end: (h) => h.complete(1, 'done') },
  'a race': { begin: (ctx) => ctx.race({ work: ctx.activity(work), late: ctx.sleep(900) }), end: (h) => h.complete(1, 'done').resolve(1) },
};

for (const mode of ['warm', 'cold'] as const) {
  describe(`what the workflow records before an open wait (${mode})`, () => {
    for (const [name, wait] of Object.entries(waits)) {
      test(name, async () => {
        let ran = 0;
        const steps: Record<string, (ctx: WorkflowContext) => unknown> = {
          record_side_effect: (ctx) => ctx.sideEffect(() => ++ran),
          upsert_memo: (ctx) => ctx.upsertMemo({ state: 'waits' }),
          upsert_search_attributes: (ctx) => ctx.upsertSearchAttributes({ state: 'waits' }),
          record_version_marker: (ctx) => ctx.patched('new-way'),
        };
        for (const [type, step] of Object.entries(steps)) {
          ran = 0;
          const definition = defineWorkflow(
            'test.records',
            async (ctx) => {
              let on = false;
              let state = 'before';
              let seen: string | null = null;
              ctx.setSignalHandler(go, () => {
                on = true;
              });
              ctx.setSignalHandler(look, () => {
                seen = state;
              });
              const open = wait.begin(ctx, () => on);
              await ctx.sleep(1);
              await step(ctx);
              state = 'after';
              await open;
              return seen;
            },
            { signals: [go, asked, look] },
          ) as WorkflowDefinition<readonly unknown[], unknown>;
          const { results, history } = await drive(definition, [(h) => h.fire(name === 'a race' ? 3 : 2), (h) => h.signal('test.look'), wait.end], options(), mode);
          const sent = results.map((result) => result.steps.flatMap((each) => (each.kind === 'command' ? [each.command.type] : [])));
          assert.deepEqual(sent.slice(1, 3), [[type], []], `${type}: ${JSON.stringify(sent)}`);
          assert.equal(sent[3]?.includes('complete_workflow'), true, `${type}: ${JSON.stringify(results[3])}`);
          assert.equal(results[3]?.outcome === 'completed' ? results[3].result : null, 'after', 'the handler finds the workflow at its wait');
          assert.equal(ran, type === 'record_side_effect' ? 1 : 0);
          assert.deepEqual((await replay(definition, history.events, options())).steps, []);
        }
      });
    }
  });
}
