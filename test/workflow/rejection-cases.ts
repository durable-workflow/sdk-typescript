// Workloads that reject durable promises nobody awaits: losing race members,
// cancelled selection losers, cancelled group siblings, scope-cancelled
// members, refused shapes and disposed runs. The unhandled-rejection tests run
// them in-process with listeners, and in a child process under Node's default
// fatal `--unhandled-rejections` mode.

import assert from 'node:assert/strict';

import { defineActivity, defineWorkflow, WorkflowRun, type WorkflowDefinition } from '../../src/index.ts';
import {
  assertColdReplay,
  corpus,
  jitter,
  newRun,
  prefix,
  prng,
  randomPlan,
  runPlan,
  scenarioBody,
  upgradeVariants,
  assertUpgrade,
} from '../corpus/harness.ts';
import { drive, options } from './support.ts';

const a = defineActivity<[], string>('rejection.a');
const b = defineActivity<[], string>('rejection.b');
const next = defineActivity<[], string>('rejection.next');

type Definition = WorkflowDefinition<readonly unknown[], unknown>;

function workflow(name: string, run: Parameters<typeof defineWorkflow>[1]): Definition {
  return defineWorkflow(name, run) as Definition;
}

const targeted: Array<[string, () => Promise<void>]> = [
  [
    'an activity nobody awaits fails',
    async () => {
      const definition = workflow('rejection.unawaited', async (ctx) => {
        ctx.activity(a);
        await ctx.sleep(1);
        return 'done';
      });
      const { results } = await drive(definition, [(history) => history.fail(1, 'nobody listens').fire(2)]);
      assert.equal(results.at(-1)?.outcome, 'completed');
    },
  ],
  [
    'a race handle nobody awaits rejects',
    async () => {
      const definition = workflow('rejection.unawaited-race', async (ctx) => {
        ctx.race({ work: ctx.activity(a), tick: ctx.sleep(5) });
        return ctx.activity(next);
      });
      const { results } = await drive(definition, [
        (history) => history.fail(1, 'work failed').resolve(1, 'failed').complete(3, 'N'),
      ]);
      assert.equal(results.at(-1)?.outcome, 'completed');
    },
  ],
  [
    'cancelled losers, siblings and scope members reject after the workflow moved on',
    async () => {
      const definition = workflow('rejection.cancelled', async (ctx) => {
        const s = await ctx.race({ work: ctx.activity(a), tick: ctx.sleep(1) });
        await s.cancelLosers();
        try {
          await ctx.all([ctx.activity(a), ctx.activity(b), ctx.sleep(9)], { onFailure: 'cancel_remaining' });
        } catch {
          // The first failure; the siblings' cancellations follow.
        }
        return ctx.activity(next);
      });
      const { results } = await drive(definition, [
        (history) => history.fire(2).resolve(2),
        (history) => history.cancelActivity(1).fail(4, 'member failed').cancelActivity(3).cancelTimer(5),
        (history) => history.complete(6, 'N'),
      ]);
      assert.equal(results.at(-1)?.outcome, 'completed');
    },
  ],
  [
    'a branch member throws after its durable call while a sibling is open',
    async () => {
      const definition = workflow('rejection.branch-throws', async (ctx) => {
        try {
          await ctx.all([
            async (m) => {
              await m.activity(a);
              throw new Error('branch failed');
            },
            ctx.activity(b),
          ]);
        } catch {
          return 'caught';
        }
        return 'unreachable';
      });
      const { results } = await drive(definition, [(history) => history.complete(1, 'A').complete(2, 'B')]);
      assert.equal(results.at(-1)?.outcome, 'completed');
    },
  ],
  [
    'a refused native-promise member later rejects',
    async () => {
      const definition = workflow('rejection.refused-member', async (ctx) => {
        await ctx.all([
          (async () => {
            await Promise.resolve();
            throw new Error('the refused member fails on its own');
          })() as never,
          ctx.activity(b),
        ]);
      });
      const run = new WorkflowRun(definition, options());
      const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      assert.equal(result.outcome, 'refused');
      run.dispose();
    },
  ],
  [
    'every branch of a native Promise.all fails',
    async () => {
      const definition = workflow('rejection.native-all', async (ctx) => {
        await Promise.all([ctx.activity(a), (async () => ctx.activity(b))()]);
      });
      const { results } = await drive(definition, [(history) => history.fail(1, 'first').fail(2, 'second')]);
      assert.equal(results.at(-1)?.outcome, 'failed');
    },
  ],
  [
    'native Promise.race over a condition is refused without a rejection',
    async () => {
      const definition = workflow('rejection.native-race', async (ctx) => {
        await Promise.race([ctx.condition('ready', () => false), ctx.activity(b)]);
      });
      const run = new WorkflowRun(definition, options());
      const result = await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      assert.equal(result.outcome, 'refused');
      run.dispose();
    },
  ],
  [
    'a run disposed while workflow code awaits',
    async () => {
      const definition = workflow('rejection.disposed', async (ctx) => {
        try {
          await ctx.activity(a);
        } finally {
          await ctx.activity(b);
        }
      });
      const run = new WorkflowRun(definition, options());
      await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
      run.dispose();
    },
  ],
  [
    'a saga whose compensation fails, and one disposed while it compensates',
    async () => {
      const failing = workflow('rejection.saga', async (ctx) => {
        try {
          await ctx.saga().run(async (saga) => {
            saga.addCompensation(b);
            saga.addCompensation('throws', () => Promise.reject(new Error('compensation failed')));
            await ctx.activity(a);
          });
        } catch {
          // A SagaCompensationFailed the workflow handles.
        }
        return ctx.activity(next);
      });
      const { results } = await drive(failing, [(history) => history.fail(1, 'forward failed'), (history) => history.complete(2, 'N')]);
      assert.equal(results.at(-1)?.outcome, 'completed');
      const pending = workflow('rejection.saga-disposed', async (ctx) => {
        const saga = ctx.saga();
        saga.addCompensation(b);
        await saga.compensate(new Error('forward failed'));
        return 'compensated';
      });
      const disposed = await drive(pending, []);
      assert.equal(disposed.results.at(-1)?.outcome, 'open');
    },
  ],
];

/** Runs every workload once. `randomIterations` adds randomized corpus replays. */
export async function runRejectionCases(randomIterations: number): Promise<{ cases: number; replays: number }> {
  let replays = 0;
  for (const [, run] of targeted) {
    await run();
  }
  for (const scenario of corpus.scenarios) {
    const body = scenarioBody(scenario.id);
    for (const turn of scenario.turns) {
      const run = newRun(scenario, body, jitter());
      await run.activate(prefix(scenario, turn.history_through));
      run.dispose();
      replays++;
    }
    await assertColdReplay(scenario, body, jitter());
    replays++;
    for (let iteration = 0; iteration < randomIterations; iteration++) {
      const random = prng(0x5eed + iteration);
      await runPlan(scenario, body, randomPlan(scenario, random), random, scenario.id);
      for (const variant of upgradeVariants(scenario.id, random)) {
        await assertUpgrade(scenario, variant, random, scenario.id);
      }
      replays++;
    }
  }
  return { cases: targeted.length, replays };
}

export const targetedCaseNames = targeted.map(([name]) => name);
