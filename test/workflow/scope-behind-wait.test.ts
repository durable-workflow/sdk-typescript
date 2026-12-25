// The workflow starts a wait, goes on, and opens a scope while the wait is
// open. From 3.79.0 on, the Server opens the wait with the checkpoint before
// the scope (sdk-typescript#224).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, replay, type Step, type WorkflowContext, type WorkflowDefinition, type WorkflowTaskRoutes } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { drive, type History, options } from './support.ts';

const prepare = defineActivity<[], string>('test.prepare');
const approve = defineSignal<[]>('test.approve');
const deny = defineSignal<[]>('test.deny');
const note = defineSignal<[]>('test.note');

const names = (steps: readonly Step[]): string[] => steps.map((step) => (step.kind === 'route' ? step.route : step.command.type));

/** A cold replay of the whole history sends nothing new. */
async function replaysClean(definition: WorkflowDefinition<readonly unknown[], unknown>, history: History): Promise<void> {
  const replayed = await replay(definition, history.events);
  assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
  assert.deepEqual(replayed.steps, []);
}

const takesWaits = (): WorkflowTaskRoutes & { checkpoints: number } => Object.assign(stubRoutes(), { checkpointWaits: true });

function workflow(wait: (ctx: WorkflowContext) => PromiseLike<unknown>) {
  return defineWorkflow(
    'test.scope-behind-wait',
    async (ctx) => {
      let notes = 0;
      ctx.setSignalHandler(note, () => {
        notes += 1;
      });
      const waiting = wait(ctx);
      const prepared = await ctx.cancellationScope((scope) => scope.activity(prepare));
      await waiting;
      return `${prepared}, ${notes}`;
    },
    { signals: [approve, deny, note] },
  );
}

/** Each kind of wait, the steps it takes, and how it ends. */
const waits: Record<string, { wait: (ctx: WorkflowContext) => PromiseLike<unknown>; opens: string[]; end: (history: History) => void }> = {
  signal: { wait: (ctx) => ctx.waitForSignal(approve), opens: ['open_signal_wait'], end: (h) => void h.signal('test.approve') },
  'signal with a time limit': {
    wait: (ctx) => ctx.waitForSignal(approve, { timeout: 60 }),
    opens: ['open_signal_wait'],
    end: (h) => void h.signal('test.approve'),
  },
  race: {
    wait: (ctx) => ctx.race({ yes: ctx.waitForSignal(approve), no: ctx.waitForSignal(deny) }),
    opens: ['open_signal_wait', 'open_signal_wait'],
    end: (h) => void h.signal('test.deny'),
  },
};

describe('A scope that opens while a wait is open', () => {
  for (const [name, { wait, opens, end }] of Object.entries(waits)) {
    test(`${name}: the checkpoint opens the wait, and the scope goes on`, async () => {
      const definition = workflow(wait);
      for (const mode of ['warm', 'cold'] as const) {
        const routes = takesWaits();
        const { results, history } = await drive(definition, [(h) => h.complete(opens.length + 2, 'ready'), end], options({ routes }), mode);
        const first = results[0]?.steps ?? [];
        assert.deepEqual(names(first), ['cancellation-scopes/checkpoint', 'cancellation-scopes/open', 'schedule_activity'], JSON.stringify(results[0]));
        const [checkpoint] = first;
        assert.deepEqual(
          checkpoint?.kind === 'route' && 'commands' in checkpoint ? checkpoint.commands.map(({ command }) => command.type) : null,
          opens,
        );
        const last = results.at(-1);
        assert.equal(last?.outcome === 'completed' ? last.result : JSON.stringify(last), 'ready, 0');
        await replaysClean(definition, history);
      }
    });

    test(`${name}: a repeated task goes on behind the checkpoint of the first`, async () => {
      const definition = workflow(wait);
      const fresh = (await drive(definition, [], options({ routes: takesWaits() }))).results[0]?.steps ?? [];
      for (const sent of [1, 2]) {
        const again = await drive(definition, [], options({ routes: takesWaits() }), 'cold', (history) => void history.record(fresh.slice(0, sent)));
        assert.deepEqual(again.results[0]?.steps, fresh.slice(sent), `${sent}`);
      }
    });

    test(`${name}: on an older Server the refusal names the version`, async () => {
      const { results } = await drive(workflow(wait), [], options({ routes: stubRoutes() }));
      const [first] = results;
      assert.ok(first?.outcome === 'refused', JSON.stringify(first));
      assert.match(first.refusal.message, /a cancellation scope was opened after .*wait.* before Server 3\.79\.0\. Open the scope before it/);
    });
  }

  test('a replay without a Server, as for a query, takes a history that ends before the wait and the scope', async () => {
    const definition = defineWorkflow(
      'test.scope-behind-later-wait',
      async (ctx) => {
        await ctx.activity(prepare);
        const waiting = ctx.waitForSignal(approve);
        await ctx.cancellationScope((scope) => scope.activity(prepare));
        await waiting;
      },
      { signals: [approve] },
    );
    let before: History['events'] = [];
    const goOn = (history: History): void => {
      history.complete(1, 'ready');
      before = [...history.events];
    };
    const { results } = await drive(definition, [goOn], options({ routes: takesWaits() }));
    assert.deepEqual(names(results[1]?.steps ?? []), ['cancellation-scopes/checkpoint', 'cancellation-scopes/open', 'schedule_activity']);
    const replayed = await replay(definition, before);
    assert.equal(replayed.outcome, 'open', JSON.stringify(replayed));
  });

  test('a condition that becomes true while the scope runs', async () => {
    const definition = defineWorkflow(
      'test.condition-behind-wait',
      async (ctx) => {
        let notes = 0;
        ctx.setSignalHandler(note, () => {
          notes += 1;
        });
        const waiting = ctx.condition('noted', () => notes > 0, { timeout: 60 });
        const prepared = await ctx.cancellationScope((scope) => scope.activity(prepare));
        return [prepared, await waiting];
      },
      { signals: [note] },
    );
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(definition, [(h) => h.signal('test.note'), (h) => h.complete(3, 'ready')], options({ routes: takesWaits() }), mode);
      assert.deepEqual(names(results[0]?.steps ?? []), ['cancellation-scopes/checkpoint', 'cancellation-scopes/open', 'schedule_activity']);
      const last = results.at(-1);
      assert.deepEqual(last?.outcome === 'completed' ? last.result : JSON.stringify(last), ['ready', true]);
      await replaysClean(definition, history);
    }
  });

  test('a step that ends the task is still refused, without a version', async () => {
    const definition = defineWorkflow('test.behind-continue', async (ctx) => {
      const waiting = ctx.waitForSignal(approve);
      ctx.signalExternalWorkflow('other', approve).ignore();
      await ctx.cancellationScope((scope) => scope.activity(prepare));
      await waiting;
    });
    const [first] = (await drive(definition, [], options({ routes: takesWaits() }))).results;
    assert.ok(first?.outcome === 'refused' && /after signal_external_workflow .*cannot carry signal_external_workflow\. Open/.test(first.refusal.message), JSON.stringify(first));
  });
});
