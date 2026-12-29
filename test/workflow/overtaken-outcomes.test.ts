// An outcome recorded while a task delivers a cancellation at the same wait.
// Native lists the outcome first, but the workflow saw the cancellation. The
// histories were recorded on Native 3.73.0.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineWorkflow, fromEnvelope, type HistoryEvent, replay, type Step, type WorkflowDefinition, WorkflowRun, type WorkflowTaskRoutes } from '../../src/index.ts';
import { stubRoutes } from '../corpus/harness.ts';
import { overtaken } from './fixtures/overtaken/workflows.ts';
import { drive, type History, options } from './support.ts';

interface Recorded {
  workflow_type: string;
  args: unknown[];
  status: string;
  history: HistoryEvent[];
}

const recorded = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'overtaken', 'native-3.73.0.json'), 'utf8')) as Recorded[];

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

describe('A group member that finishes while the cancellation of its group is delivered', () => {
  for (const run of recorded) {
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
});

// The step that the workflow waits for isn't sent, so the delivery takes its
// place. Another step of the scope has been running since an earlier task.
for (const mode of ['warm', 'cold'] as const) {
  test(`an outcome recorded just before the delivery in place of a new step is seen by the task that delivers (${mode})`, async () => {
    const work = defineActivity<[], string>('ov.work');
    const definition = defineWorkflow('ov.new-step', async (ctx) => {
      let started: PromiseLike<string> | undefined;
      const ended = await ctx
        .cancellationScope(async (scope) => {
          const step = scope.activity(work);
          step.ignore();
          started = step;
          await ctx.cancellationShield(() => ctx.sleep(1));
          await scope.sleep(60);
        })
        .catch((error: unknown) => (error instanceof CancelledError ? 'cancelled' : 'failed'));
      const outcome = await (started as PromiseLike<string>).then(null, (error: unknown) => (error instanceof CancelledError ? 'cancelled too' : 'failed'));
      return [ended, outcome];
    }) as WorkflowDefinition<readonly unknown[], unknown>;
    let history: History | undefined;
    const events = (): HistoryEvent[] => (history as History).events;
    const routes: WorkflowTaskRoutes = {
      ...stubRoutes(),
      deliverScope: (request) => {
        (history as History).complete(2, 'done').record([{ kind: 'route', route: 'cancellation-scopes/deliver', ...request } as Step]);
        return { delivered: true };
      },
      recordedSince: (known: number) => events().slice(known),
    };
    const scopeId = (h: History): string => String(h.events.find(({ event_type }) => event_type === 'CancellationScopeOpened')?.payload['scope_id']);
    const { results } = await drive(definition, [(h) => h.propagateScopeRequest(scopeId(h), 'root').fire(3)], options({ routes }), mode, (created) => {
      history = created;
    });
    const again = await replay(definition, events());
for (const result of [results.at(-1), again]) {
      assert.deepEqual(result?.outcome === 'completed' ? result.result : result, ['cancelled', 'done']);
    }
  });
}
