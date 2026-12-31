// Test support: a scripted stand-in for the Server that records each step as
// the history event Native writes for it, so a test can drive a workflow
// through several tasks without hand-writing frames.

import assert from 'node:assert/strict';
import { type ActivationResult, type HistoryEvent, type Step, type TaskStart, type WorkflowDefinition, WorkflowRun, type WorkflowRunOptions, type WorkflowTaskRoutes } from '../../src/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { ServerHistory, UNNUMBERED } from '../../src/testing/server-history.ts';

export { decodeTestEnvelopes, MESSAGE_STREAM_SIGNAL } from '../../src/testing/server-history.ts';

export class History extends ServerHistory {
  /** A history that goes on from `events`. */
  static from(events: readonly HistoryEvent[]): History {
    const history = new History();
    history.events.splice(0, Infinity, ...structuredClone(events));
    history.runCancellation = (events.find(({ event_type: type }) => type === 'CooperativeCancellationRequested')?.payload['workflow_command_id'] as string | undefined) ?? null;
    return history;
  }

  /** What happens on the Server while the next task runs, before its steps are recorded. */
  meanwhile?: (history: History) => unknown;

  override record(steps: readonly Step[]): this {
    this.meanwhile?.(this);
    delete this.meanwhile;
    return super.record(steps);
  }

  /** What the current task sent through routes. */
  sent: Step[] = [];
  /** Whether a step of a scope still has to stop, so that a delivery only gets prepared. */
  holds = false;
  /** What happens on the Server right before it records a delivery to a scope, or null for the run. */
  onDelivery?: (scopeId: string | null, sequence: number) => unknown;

  /** The routes of a Server that records here what a task asks for. `instead` takes the place of some. */
  routes(instead: Partial<WorkflowTaskRoutes> = {}): WorkflowTaskRoutes {
    const send = (step: Step): void => {
      this.sent.push(step);
      this.record([step]);
    };
    return {
      openScope: (request) => {
        const delivered = this.events.some(({ event_type: type, payload }) => type === 'CancellationScopeDeliveryPrepared' && payload['scope_id'] === request.parent_scope_id);
        assert.ok(!delivered, 'cancellation_scope_parent_delivery_prepared');
        const scope_id = `scope-${1 + this.events.filter(({ event_type: type }) => type === 'CancellationScopeOpened').length}`;
        send({ kind: 'route', route: 'cancellation-scopes/open', scope_id, ...request });
        return { scope_id };
      },
      checkpoint: ({ start_sequence, commands }) => {
        let next = start_sequence;
        send({ kind: 'route', route: 'cancellation-scopes/checkpoint', start_sequence, commands: commands.map((command) => ({ sequence: UNNUMBERED.has(command.type) ? null : next++, command })) });
      },
      deliverScope: ({ scope_id, request_id: _, ...at }) => {
        this.onDelivery?.(scope_id, at.sequence);
        if (this.holds) {
          this.prepareDelivery(scope_id, at);
          return { delivered: false };
        }
        if (!this.deliverPrepared(scope_id)) {
          send({ kind: 'route', route: 'cancellation-scopes/deliver', scope_id, ...deliveredAt(at) });
        }
        return { delivered: true };
      },
      deliverRunCancellation: ({ request_id: _, ...at }) => {
        this.onDelivery?.(null, at.sequence);
        send({ kind: 'route', route: 'deliver-cancellation', ...deliveredAt(at) });
        return { delivered: true };
      },
      recordedSince: (known) => this.events.slice(known),
      ...instead,
    };
  }

  /** The `result` of the current task with what it sent through routes. */
  whole(result: ActivationResult): ActivationResult {
    const sent = this.sent.splice(0);
    return ['refused', 'nondeterminism', 'released'].includes(result.outcome) ? result : ({ ...result, steps: [...sent, ...commands(result)] } as ActivationResult);
  }

  /** Ends the current task: records what its `result` still has to send. */
  finish(result: ActivationResult): ActivationResult {
    this.record(commands(result));
    return this.whole(result);
  }
}

const commands = ({ steps }: ActivationResult): Step[] => steps.filter(({ kind }) => kind !== 'route');

/** The place of a delivery, without what a step leaves out. */
function deliveredAt({ sequence, call_kind, sequence_span, operation_sequence, operation_sequence_span }: Omit<Parameters<NonNullable<WorkflowTaskRoutes['deliverRunCancellation']>>[0], 'request_id'>) {
  return { sequence, call_kind, ...(sequence_span === 1 ? {} : { sequence_span }), ...(operation_sequence === null ? {} : { operation_sequence, operation_sequence_span }) };
}

/** Options of a run. `drive` has the history answer each route that isn't in `routes`. */
export function options({ routes, ...extra }: Omit<WorkflowRunOptions, 'routes'> & { routes?: Partial<WorkflowTaskRoutes> } = {}): WorkflowRunOptions {
  return { ...extra, ...(routes === undefined ? {} : { routes: routes as WorkflowTaskRoutes }) };
}

/** One task of a new worker on a copy of `events`. */
export async function task(definition: WorkflowDefinition<readonly unknown[], unknown>, events: readonly HistoryEvent[], { routes, ...runOptions }: WorkflowRunOptions = {}, start?: TaskStart): Promise<ActivationResult> {
  const history = History.from(events);
  const run = new WorkflowRun(definition, runOptions);
  try {
    return history.whole(await run.activate(history.events, start, history.routes(routes)));
  } finally {
    run.dispose();
  }
}

/**
 * Drives a workflow through tasks. Each script entry appends what happens
 * before the next task; the steps of the previous task are recorded first.
 * `prepare` runs before the first task. A `history` with `whole` also has the
 * events a Server adds by itself. Returns every task's result.
 */
export async function drive(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: ReadonlyArray<(history: History, result: ActivationResult) => unknown>,
  { routes: instead, ...runOptions }: WorkflowRunOptions = {},
  mode: 'warm' | 'cold' = 'warm',
  prepare: (history: History) => unknown = () => undefined,
  history = new History(),
): Promise<{ results: ActivationResult[]; history: History }> {
  const routes = history.routes(instead);
  prepare(history);
  const results: ActivationResult[] = [];
  let run = new WorkflowRun(definition, runOptions);
  try {
    let result = history.finish(await run.activate(history.events, history.handOut(), routes));
    results.push(result);
    for (const entry of script) {
      entry(history, result);
      if (mode === 'cold' || run.closed) {
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
      }
      const start = history.handOut();
      try {
        result = history.finish(await run.activate(history.events, start, routes));
      } catch (error) {
        if (!(error instanceof OutdatedRunError)) {
          throw error;
        }
        // As a worker does: the run went on without a record, and replays its history.
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
        result = history.finish(await run.activate(history.events, start, routes));
      }
      results.push(result);
    }
  } finally {
    run.dispose();
  }
  return { results, history };
}
