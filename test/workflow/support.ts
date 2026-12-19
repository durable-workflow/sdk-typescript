// Test support: a scripted stand-in for the Server that records each step as
// the history event Native writes for it, so a test can drive a workflow
// through several tasks without hand-writing frames.

import {
  type ActivationResult,
  type HistoryEvent,
  type Step,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowRunOptions,
} from '../../src/index.ts';
import { capabilities, stubRoutes } from '../corpus/harness.ts';

const FRAME = [
  'parallel_group_id',
  'parallel_group_kind',
  'parallel_group_mode',
  'parallel_group_base_sequence',
  'parallel_group_size',
  'parallel_group_index',
  'parallel_group_policy',
  'selection_member_key',
  'selection_member_index',
  'selection_member_base_sequence',
  'selection_member_size',
  'selection_member_kind',
  'parallel_group_path',
];

function frame(fields: Record<string, unknown>): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const key of FRAME) {
    if (key in fields) {
      result[key] = fields[key];
    }
  }
  return result;
}

export class History {
  readonly events: HistoryEvent[] = [{ sequence: 1, id: 'event-1', event_type: 'WorkflowStarted', payload: {} }];
  readonly #commands = new Map<number, Record<string, unknown>>();

  add(event_type: string, payload: Record<string, unknown>): this {
    const sequence = this.events.length + 1;
    this.events.push({ sequence, id: `event-${sequence}`, event_type, payload });
    return this;
  }

  /** Records the steps one task sent, as Native would. */
  record(steps: readonly Step[]): this {
    for (const step of steps) {
      if (step.kind === 'route') {
        if (step.route === 'cancellation-scopes/open') {
          this.add('CancellationScopeOpened', {
            sequence: step.sequence,
            scope_id: step.scope_id,
            parent_scope_id: step.parent_scope_id,
            shield_parent: step.shield_parent,
          });
        } else {
          this.add('CancellationScopeDeliveryPrepared', {
            scope_id: step.scope_id,
            sequence: step.sequence,
            call_kind: step.call_kind,
          });
          this.add('CancellationScopeDelivered', { scope_id: step.scope_id, sequence: step.sequence });
        }
        continue;
      }
      const command = step.command;
      const sequence = step.sequence;
      switch (command.type) {
        case 'schedule_activity':
          this.#commands.set(sequence as number, command);
          this.add('ActivityScheduled', {
            sequence,
            activity_type: command['activity_type'],
            activity_execution_id: `activity-${String(sequence)}`,
            ...(command['cancellation_scope_id'] === undefined
              ? {}
              : { activity: { cancellation_scope_id: command['cancellation_scope_id'] } }),
            ...frame(command),
          });
          break;
        case 'start_timer':
          this.#commands.set(sequence as number, command);
          this.add('TimerScheduled', {
            sequence,
            timer_id: `timer-${String(sequence)}`,
            delay_seconds: command['delay_seconds'],
            ...(command['cancellation_scope_id'] === undefined ? {} : { cancellation_scope_id: command['cancellation_scope_id'] }),
            ...frame(command),
          });
          break;
        case 'request_scope_cancellation':
          this.add('CancellationScopeRequested', { scope_id: command['scope_id'], request_id: 'scope-request-1' });
          this.add('ScopeCancellationRequested', {
            sequence,
            scope_id: command['scope_id'],
            request_outcome: 'accepted',
            request_id: 'scope-request-1',
            reason: command['reason'] ?? null,
          });
          break;
        case 'cancel_selection_operation':
          this.add('SelectionOperationCancelled', { ...command });
          break;
        case 'complete_workflow':
          this.add('WorkflowCompleted', { output: command['result'] });
          break;
        case 'fail_workflow':
          this.add('WorkflowFailed', { message: command['message'] });
          break;
        default:
          throw new Error(`the test Server does not record ${command.type}`);
      }
    }
    return this;
  }

  #scheduled(sequence: number): Record<string, unknown> {
    const command = this.#commands.get(sequence);
    if (command === undefined) {
      throw new Error(`nothing was scheduled at sequence ${sequence}`);
    }
    return command;
  }

  complete(sequence: number, result: unknown): this {
    const command = this.#scheduled(sequence);
    return this.add('ActivityCompleted', { sequence, activity_type: command['activity_type'], result, ...frame(command) });
  }

  fail(sequence: number, message: string): this {
    const command = this.#scheduled(sequence);
    return this.add('ActivityFailed', { sequence, activity_type: command['activity_type'], message, ...frame(command) });
  }

  fire(sequence: number): this {
    const command = this.#scheduled(sequence);
    return this.add('TimerFired', { sequence, delay_seconds: command['delay_seconds'], ...frame(command) });
  }

  cancelActivity(sequence: number): this {
    const command = this.#scheduled(sequence);
    return this.add('ActivityCancelled', { sequence, activity_type: command['activity_type'], ...frame(command) });
  }

  cancelTimer(sequence: number): this {
    const command = this.#scheduled(sequence);
    return this.add('TimerCancelled', { sequence, delay_seconds: command['delay_seconds'], ...frame(command) });
  }

  /** Records SelectionResolved for the member scheduled at `sequence`. */
  resolve(sequence: number, outcome: 'completed' | 'failed' = 'completed'): this {
    const command = this.#scheduled(sequence);
    return this.add('SelectionResolved', {
      selection_group_id: command['parallel_group_id'],
      member_key: command['selection_member_key'],
      member_index: command['selection_member_index'],
      outcome,
    });
  }
}

export function options(extra: WorkflowRunOptions = {}): WorkflowRunOptions {
  return { capabilities: capabilities(), routes: stubRoutes(), ...extra };
}

/**
 * Drives a workflow through tasks. Each script entry appends the events the
 * Server writes before the next task; the steps of the previous task are
 * recorded first. Returns every task's result.
 */
export async function drive(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: ReadonlyArray<(history: History, result: ActivationResult) => void>,
  runOptions: WorkflowRunOptions = options(),
  mode: 'warm' | 'cold' = 'warm',
): Promise<{ results: ActivationResult[]; history: History }> {
  const history = new History();
  const results: ActivationResult[] = [];
  let run = new WorkflowRun(definition, runOptions);
  try {
    let result = await run.activate(history.events);
    results.push(result);
    for (const entry of script) {
      history.record(result.steps);
      entry(history, result);
      if (mode === 'cold') {
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
      }
      result = await run.activate(history.events);
      results.push(result);
    }
    history.record(result.steps);
  } finally {
    run.dispose();
  }
  return { results, history };
}
