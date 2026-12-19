// Test support: a scripted stand-in for the Server that records each step as
// the history event Native writes for it, so a test can drive a workflow
// through several tasks without hand-writing frames.

import {
  type ActivationResult,
  type HistoryEvent,
  type Step,
  type TaskClaim,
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

interface Received {
  signalId: string;
  name: string;
  waitId: string;
  args: unknown[];
  claimed: boolean;
}

const EPOCH = Date.parse('2026-01-01T00:00:00Z');

export class History {
  readonly events: HistoryEvent[] = [
    { sequence: 1, id: 'event-1', event_type: 'WorkflowStarted', payload: {}, recorded_at: new Date(EPOCH).toISOString() },
  ];
  readonly #commands = new Map<number, Record<string, unknown>>();
  /** The test clock, in ms. */
  now = EPOCH;
  #ids = 0;
  #signalWaits = new Map<number, { name: string; waitId: string; applied: boolean }>();
  #received: Received[] = [];
  #conditions = new Map<number, { waitId: string; timed: boolean; open: boolean }>();
  #applications: Array<() => void> = [];
  #updates = new Map<string, { name: string; args: unknown[] }>();

  add(event_type: string, payload: Record<string, unknown>): this {
    const sequence = this.events.length + 1;
    this.events.push({ sequence, id: `event-${sequence}`, event_type, payload, recorded_at: new Date(this.now).toISOString() });
    return this;
  }

  advance(seconds: number): this {
    this.now += seconds * 1000;
    return this;
  }

  #openCondition(): number | undefined {
    for (const [sequence, condition] of this.#conditions) {
      if (condition.open) {
        return sequence;
      }
    }
    return undefined;
  }

  #closeCondition(sequence: number, extra: Record<string, unknown>): void {
    const condition = this.#conditions.get(sequence);
    if (condition === undefined) {
      return;
    }
    condition.open = false;
    this.add('ConditionWaitSatisfied', { sequence, condition_wait_id: condition.waitId, ...extra });
    if (condition.timed) {
      this.add('TimerCancelled', { sequence, timer_kind: 'condition_timeout', condition_wait_id: condition.waitId });
    }
  }

  /** A signal arrives. Returns the claim of the task Native leases for it. */
  signal(name: string, args: unknown[] = []): TaskClaim {
    const signalId = `signal-${++this.#ids}`;
    let waitId = `signal-command:${signalId}`;
    for (const wait of this.#signalWaits.values()) {
      if (wait.name === name && !wait.applied && !this.#received.some((entry) => entry.waitId === wait.waitId)) {
        waitId = wait.waitId;
      }
    }
    const received: Received = { signalId, name, waitId, args, claimed: false };
    this.#received.push(received);
    this.add('SignalReceived', { signal_id: signalId, signal_name: name, signal_wait_id: waitId, arguments: args });
    return { kind: 'signal', signalId };
  }

  /** Native applies the claimed signal when the task that handles it completes. */
  #applySignal(signalId: string): void {
    const received = this.#received.find((entry) => entry.signalId === signalId);
    if (received === undefined || received.claimed) {
      return;
    }
    received.claimed = true;
    this.add('MessageCursorAdvanced', { stream_key: 'instance:test' });
    let bound: number | undefined;
    for (const [sequence, wait] of this.#signalWaits) {
      if (wait.waitId === received.waitId && !wait.applied) {
        wait.applied = true;
        bound = sequence;
      }
    }
    const value = received.args.length === 1 ? received.args[0] : received.args.length === 0 ? true : received.args;
    this.add('SignalApplied', {
      signal_id: signalId,
      signal_name: received.name,
      signal_wait_id: received.waitId,
      value,
      ...(bound === undefined ? {} : { sequence: bound }),
    });
    if (bound === undefined) {
      const open = this.#openCondition();
      if (open !== undefined) {
        this.#closeCondition(open, { workflow_signal_id: signalId });
      }
    }
  }

  /** An update arrives. Returns the claim of the task Native leases for it. */
  update(name: string, args: unknown[] = []): TaskClaim {
    const updateId = `update-${++this.#ids}`;
    this.#updates.set(updateId, { name, args });
    this.add('UpdateAccepted', { update_id: updateId, update_name: name, arguments: args });
    return { kind: 'update', updateId };
  }

  /** The claim of the task Native leases after an update was applied while a condition wait was open. */
  conditionInput(updateId: string): TaskClaim {
    const sequence = this.#openCondition();
    const applied = this.events.find((event) => event.event_type === 'UpdateApplied' && event.payload['update_id'] === updateId);
    if (sequence === undefined || applied === undefined) {
      throw new Error('no open condition wait or applied update');
    }
    return { kind: 'condition_input', conditionWaitId: (this.#conditions.get(sequence) as { waitId: string }).waitId, resumeSourceId: applied.id as string };
  }

  /** The claim's application is recorded by the next `record`, before the task's steps. */
  claimed(claim: TaskClaim | undefined): this {
    if (claim?.kind === 'signal') {
      this.#applications.push(() => {
        this.#applySignal(claim.signalId);
      });
    }
    return this;
  }

  conditionTimeout(sequence: number): this {
    const condition = this.#conditions.get(sequence);
    if (condition === undefined) {
      throw new Error(`no condition wait at sequence ${sequence}`);
    }
    condition.open = false;
    return this.add('TimerFired', { sequence, timer_kind: 'condition_timeout', condition_wait_id: condition.waitId });
  }

  childCompleted(sequence: number, result: unknown): this {
    return this.add('ChildRunCompleted', { sequence, output: result });
  }

  childFailed(sequence: number, message: string, exceptionType: string): this {
    return this.add('ChildRunFailed', { sequence, message, exception_type: exceptionType, non_retryable: true });
  }

  /** Records the steps one task sent, as Native would. */
  record(steps: readonly Step[]): this {
    const applications = this.#applications;
    this.#applications = [];
    for (const apply of applications) {
      apply();
    }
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
        case 'open_signal_wait': {
          let waitId = `wait-${String(sequence)}`;
          const buffered = this.#received.find(
            (entry) => entry.name === command['signal_name'] && !entry.claimed && entry.waitId.startsWith('signal-command:'),
          );
          if (buffered !== undefined) {
            waitId = buffered.waitId;
          }
          this.#signalWaits.set(sequence as number, { name: String(command['signal_name']), waitId, applied: false });
          this.add('SignalWaitOpened', { sequence, signal_name: command['signal_name'], signal_wait_id: waitId });
          break;
        }
        case 'open_condition_wait': {
          const waitId = `condition-${String(sequence)}`;
          const timeout = command['timeout_seconds'];
          this.#conditions.set(sequence as number, { waitId, timed: timeout !== undefined, open: true });
          this.add('ConditionWaitOpened', {
            sequence,
            condition_wait_id: waitId,
            condition_key: command['condition_key'],
            condition_definition_fingerprint: command['condition_definition_fingerprint'],
            condition_wait_occurrence_id: command['condition_wait_occurrence_id'],
            ...(timeout === undefined ? {} : { timeout_seconds: timeout }),
          });
          if (typeof timeout === 'number') {
            this.add('TimerScheduled', {
              sequence,
              timer_kind: 'condition_timeout',
              condition_wait_id: waitId,
              delay_seconds: timeout,
              fire_at: new Date(this.now + timeout * 1000).toISOString(),
            });
          }
          break;
        }
        case 'resolve_condition_wait': {
          for (const [open, condition] of this.#conditions) {
            if (condition.waitId === command['condition_wait_id'] && condition.open) {
              this.#closeCondition(open, { input_receipt_sequence: command['input_receipt_sequence'] });
            }
          }
          break;
        }
        case 'complete_update':
        case 'fail_update': {
          const updateId = String(command['update_id']);
          const update = this.#updates.get(updateId);
          if (command.type === 'complete_update') {
            this.add('UpdateApplied', { update_id: updateId, update_name: update?.name, sequence, arguments: update?.args });
            this.add('UpdateCompleted', { update_id: updateId, update_name: update?.name, sequence, result: command['result'] });
          } else {
            this.add('UpdateCompleted', {
              update_id: updateId,
              update_name: update?.name,
              sequence,
              failure_id: `failure-${updateId}`,
              message: command['message'],
              exception_type: command['exception_type'],
            });
          }
          this.add('MessageCursorAdvanced', { stream_key: 'instance:test' });
          break;
        }
        case 'start_child_workflow':
          this.#commands.set(sequence as number, command);
          this.add('ChildWorkflowScheduled', {
            sequence,
            child_workflow_type: command['workflow_type'],
            child_workflow_instance_id: command['workflow_id'] ?? `child-${String(sequence)}`,
            ...frame(command),
          });
          break;
        case 'record_side_effect':
          this.add('SideEffectRecorded', { sequence, result: command['result'] });
          break;
        case 'record_version_marker':
          this.add('VersionMarkerRecorded', {
            sequence,
            change_id: command['change_id'],
            version: command['version'],
            min_supported: command['min_supported'],
            max_supported: command['max_supported'],
          });
          break;
        case 'continue_as_new':
          this.add('WorkflowContinuedAsNew', { sequence, continued_to_run_id: 'run-2', closed_reason: 'continued' });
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
function asClaim(value: unknown): TaskClaim | undefined {
  if (value !== null && typeof value === 'object' && 'kind' in value) {
    const kind = (value as { kind: unknown }).kind;
    if (kind === 'signal' || kind === 'update' || kind === 'condition_input') {
      return value as TaskClaim;
    }
  }
  return undefined;
}

/**
 * Drives a workflow through tasks. A script entry may return the claim of the
 * next task (`history.signal(...)`, `history.update(...)`).
 */
export async function drive(
  definition: WorkflowDefinition<readonly unknown[], unknown>,
  script: ReadonlyArray<(history: History, result: ActivationResult) => unknown>,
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
      const claim = asClaim(entry(history, result));
      if (mode === 'cold') {
        run.dispose();
        run = new WorkflowRun(definition, runOptions);
      }
      result = await run.activate(history.events, claim);
      history.claimed(claim);
      results.push(result);
    }
    history.record(result.steps);
  } finally {
    run.dispose();
  }
  return { results, history };
}
