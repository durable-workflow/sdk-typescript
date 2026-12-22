// An outcome recorded while a task delivers a cancellation at the same wait.
// Native lists the outcome first, but the workflow saw the cancellation. The
// histories were recorded on Native 3.73.0; under SDK 0.4.4 these runs stopped
// at their next cold replay.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type ActivationResult, defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, type Step, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { overtaken } from './fixtures/overtaken/workflows.ts';
import { options } from './support.ts';

interface Recorded {
  workflow_type: string;
  args: unknown[];
  status: string;
  history: HistoryEvent[];
}

function recorded(version: string): Recorded[] {
  return JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'overtaken', `sdk-${version}.json`), 'utf8')) as Recorded[];
}

const poke = defineSignal<[]>('ov.poke');

async function activate(run: Recorded, history = run.history): Promise<ActivationResult> {
  const definition = overtaken.get(run.workflow_type) as WorkflowDefinition<readonly unknown[], unknown>;
  const activation = new WorkflowRun(definition, { ...options({ routes: stubRoutes(), input: run.args }), decodePayload: (payload) => fromEnvelope(payload) });
  try {
    return await activation.activate(history);
  } finally {
    activation.dispose();
  }
}

/** The history as Server nodes with other clocks would record it: every time in an event moves by up to an hour. */
function skewed(history: HistoryEvent[]): HistoryEvent[] {
  let hours = 1;
  return JSON.parse(
    JSON.stringify(history, (_key, value: unknown) => {
      if (typeof value !== 'string' || !/^\d{4}-\d\d-\d\dT[\d:.]+Z$/.test(value)) {
        return value;
      }
      hours = -hours;
      return new Date(Date.parse(value) + hours * 3_600_000).toISOString();
    }),
  ) as HistoryEvent[];
}

const kind = (step: Step): string => (step.kind === 'command' ? step.command.type : step.kind);

describe('A wait that settles while its cancellation is delivered', () => {
  for (const run of recorded('0.4.4').filter((candidate) => candidate.workflow_type === 'ov.flow')) {
    test(`SDK 0.4.4, ${run.args[0]}, ${run.args[1] === true ? 'scope' : 'run'}: the stopped run goes on with its cleanup`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result: ActivationResult = await activate(run, history);
        assert.ok(result.outcome !== 'nondeterminism', JSON.stringify(result));
        assert.deepEqual(result.steps.map(kind), ['schedule_activity'], 'the second cleanup step');
      }
    });
  }

  for (const run of recorded('0.4.5')) {
    test(`SDK 0.4.5, ${run.args[0]}, ${run.args[1] === true ? 'scope' : 'run'}: replays with nothing new`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result = await activate(run, history);
        assert.equal(result.outcome, 'completed', JSON.stringify(result));
        assert.deepEqual(result.steps, []);
      }
    });
  }
});

describe('A group that is cancelled after one member finished', () => {
  for (const run of recorded('0.4.4').filter((candidate) => candidate.workflow_type === 'ov.member')) {
    test(`replays with that member finished, ${run.args[0] === true ? 'scope' : 'run'}`, async () => {
      for (const history of [run.history, skewed(run.history)]) {
        const result = await activate(run, history);
        assert.equal(result.outcome, 'completed', JSON.stringify(result));
        assert.deepEqual(result.steps, []);
        // The workflow returns whether it saw the member finish.
        assert.equal((result as { result?: unknown }).result, true);
      }
    });
  }
});

describe('A group member that finishes while the cancellation of its group is delivered', () => {
  for (const run of recorded('0.4.6')) {
    const name = run.args[0] === true ? 'scope' : 'run';
    const finished = run.history.findIndex((event) => event.event_type === 'ActivityCompleted');
    const delivered = run.history.findIndex((event) => /^(CancellationScopeDelivered|CooperativeCancellationDelivered)$/.test(event.event_type)) + 1;

    test(`is seen by the task that delivers, ${name}`, async () => {
      const definition = overtaken.get(run.workflow_type) as WorkflowDefinition<readonly unknown[], unknown>;
      const known: number[] = [];
      const routes = {
        ...stubRoutes(),
        recordedSince: (count: number) => {
          known.push(count);
          return run.history.slice(count, delivered);
        },
      };
      const activation = new WorkflowRun(definition, { ...options({ routes, input: run.args }), decodePayload: (payload) => fromEnvelope(payload) });
      try {
        const result = await activation.activate(run.history.slice(0, finished));
        assert.equal(result.outcome, 'open', JSON.stringify(result));
        const [undo] = result.steps;
        assert.ok(result.steps.length === 1 && undo?.kind === 'command' && undo.command.type === 'schedule_activity');
        assert.match(JSON.stringify(undo.command), /undo the finished member/);
        assert.deepEqual(known, [finished]);
        const later = await activation.activate(run.history);
        assert.equal(later.outcome, 'completed', JSON.stringify(later));
        assert.deepEqual(later.steps, []);
      } finally {
        activation.dispose();
      }
    });

    test(`replays the same way cold, ${name}`, async () => {
      const result = await activate(run);
      assert.equal(result.outcome, 'completed', JSON.stringify(result));
      assert.deepEqual(result.steps, []);
    });
  }

  // Takes the steps that history records, without looking at the member.
  const incurious = defineWorkflow(
    'ov.member',
    async (ctx, scoped: boolean) => {
      const echo = defineActivity<[string], string>('ov.echo');
      const group = (at: Pick<typeof ctx, 'activity' | 'sleep' | 'all'>): PromiseLike<unknown> => at.all([at.activity(defineActivity<[], string>('ov.brief')), at.sleep(600)]);
      try {
        if (scoped) {
          await ctx.cancellationScope(async (scope) => {
            ctx.setSignalHandler(poke, () => scope.cancel('stop'));
            await group(scope);
          });
        } else {
          await group(ctx);
        }
      } catch {
        await ctx.activity(echo, 'undo the finished member');
      }
      await ctx.activity(echo, 'cleanup');
      return true;
    },
    { signals: [poke] },
  );

  for (const run of recorded('0.4.6')) {
    const name = run.args[0] === true ? 'scope' : 'run';
    const finished = run.history.findIndex((event) => event.event_type === 'ActivityCompleted');
    const without = run.history.filter((_, index) => index !== finished).map((event, index) => ({ ...event, sequence: index + 1 }));
    const cases = [
      { title: 'a kept run takes the next task if no outcome came before the delivery', history: without, fails: false },
      { title: 'a kept run is replaced if an outcome came before the delivery', history: run.history, fails: true },
    ];
    for (const { title, history, fails } of cases) {
      test(`${title}, ${name}`, async () => {
        const routes = { ...stubRoutes(), recordedSince: () => assert.fail('no code looks at the member, so nothing is read') };
        const activation = new WorkflowRun(incurious as never, { ...options({ routes, input: run.args }), decodePayload: (payload) => fromEnvelope(payload) });
        try {
          const first = await activation.activate(run.history.slice(0, finished));
          assert.equal(first.outcome, 'open', JSON.stringify(first));
          if (fails) {
            await assert.rejects(activation.activate(history), { name: 'OutdatedRunError' });
          } else {
            assert.equal((await activation.activate(history)).outcome, 'completed');
          }
        } finally {
          activation.dispose();
        }
      });
    }
  }
});
