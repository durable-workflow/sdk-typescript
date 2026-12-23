// Records what a run's workflow tasks do as the history events Native writes
// for them, in memory. The test environment and the SDK's own tests run on it.

import type { HistoryEvent, Step, TaskClaim } from '../workflow/protocol.ts';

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

/** The scope a wait was opened in, as Native records it on the wait's event. */
function scoped(command: Record<string, unknown>): Record<string, unknown> {
  return command['cancellation_scope_id'] === undefined ? {} : { cancellation_scope_id: command['cancellation_scope_id'] };
}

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
  /** The instance message sequence Native numbers the signal with. */
  messageSequence: number;
}

/** The reserved signal Native delivers message stream messages and cursor checkpoints as. */
export const MESSAGE_STREAM_SIGNAL = '__durable_workflow_message_stream';

/**
 * Decodes the scripted message envelopes (`{ codec: 'test', blob: args }`)
 * and leaves every other payload as it is.
 */
export function decodeTestEnvelopes(payload: unknown): unknown {
  if (payload !== null && typeof payload === 'object' && (payload as { codec?: unknown }).codec === 'test') {
    return (payload as { blob: unknown }).blob;
  }
  return payload;
}

const EPOCH = Date.parse('2026-01-01T00:00:00Z');

/** How a {@link ServerHistory} behaves. */
export interface ServerHistoryOptions {
  /** The clock's first time, in ms. */
  startedAt?: number;
  /** The payload of `WorkflowStarted`. */
  started?: Record<string, unknown>;
  /** Encodes a value a client sent, as the wire carries it. By default values stay as they are. */
  encode?: (value: unknown) => unknown;
  /**
   * Whether the history also records what Native does by itself: it passes a
   * delivered cancellation on to the scopes below, cancels a lost selection's
   * member, and closes a cancelled run as cancelled, with its open timers.
   * The scripted tests write those events themselves.
   */
  whole?: boolean;
}

const OPERATION_OUTCOMES: ReadonlySet<string> = new Set(['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled', 'TimerFired', 'TimerCancelled']);

export class ServerHistory {
  readonly events: HistoryEvent[];
  readonly #whole: boolean;
  readonly #encode: (value: unknown) => unknown;
  readonly #commands = new Map<number, Record<string, unknown>>();
  /** The test clock, in ms. */
  now: number;
  #ids = 0;
  #signalWaits = new Map<number, { name: string; waitId: string; applied: boolean; timed: boolean }>();
  #resolved = new Set<string>();
  #received: Received[] = [];
  /** The instance message cursor: the last message sequence a task applied. */
  #messageCursor = 0;
  #messageSequence = 0;
  #conditions = new Map<number, { waitId: string; timed: boolean; open: boolean }>();
  /** The time limit of each condition's latest opening, by occurrence. */
  #deadlines = new Map<string, { due: number; fixed: boolean; timeout: unknown }>();
  #applications: Array<() => void> = [];
  #updates = new Map<string, { name: string; args: unknown[] }>();
  #scopeRequests = new Map<string, string>();
  /** The run's cooperative cancellation request id, once requested. */
  runCancellation: string | null = null;
  /**
   * How Native resolves a `signal_external_workflow` command: delivered by
   * default, or the failure outcome and reason this returns.
   */
  externalSignal: (command: Record<string, unknown>) => { outcome: string; reason: string; message?: string } | null = () => null;

  constructor(options: ServerHistoryOptions = {}) {
    this.now = options.startedAt ?? EPOCH;
    this.#whole = options.whole === true;
    this.#encode = options.encode ?? ((value) => value);
    this.events = [{ sequence: 1, id: 'event-1', event_type: 'WorkflowStarted', payload: options.started ?? {}, recorded_at: new Date(this.now).toISOString() }];
  }

  /** The id of the run this one continues as. */
  nextRunId = 'run-2';
  /** Whether Native refuses a service operation call at its admission. */
  refusesService: (command: Record<string, unknown>) => boolean = (command) => command['operation_name'] === 'missing';

  /** Called when a child workflow was recorded as scheduled: Native starts it at once, before the task's next command. */
  childScheduled: (sequence: number) => void = () => undefined;

  /** A client requests the run's cooperative cancellation. */
  requestRunCancellation(reason: string | null = null, cancellation?: Record<string, unknown>): this {
    this.runCancellation = 'run-request-1';
    this.add('CooperativeCancellationRequested', { workflow_command_id: this.runCancellation, reason, ...(cancellation === undefined ? {} : { cancellation }) });
    this.#propagate('root');
    return this;
  }

  /** Whether the run is in timeout cleanup, so Native closes it as timed out. */
  timeoutCleanup = false;

  /**
   * The run's work deadline passes: Native records the start of its timeout
   * cleanup and the engine's cooperative cancellation request, cause
   * `timeout`, at the root of its own lineage.
   */
  requestTimeoutCleanup(): this {
    this.runCancellation = 'timeout-request-1';
    this.timeoutCleanup = true;
    this.add('WorkflowTimeoutCleanupStarted', { timeout_kind: 'execution', allowance_seconds: 30 });
    return this.add('CooperativeCancellationRequested', {
      workflow_command_id: this.runCancellation,
      reason: 'Workflow work deadline passed; timeout cleanup requested.',
      cancellation: {
        schema: 'durable-workflow.cancellation-context/v1',
        request_id: this.runCancellation,
        root_request_id: this.runCancellation,
        parent_request_id: null,
        source: 'system',
        cause: 'timeout',
      },
    });
  }

  /** Native propagates a cancellation request to a scope (from the run, or an ancestor's delivery). */
  propagateScopeRequest(scopeId: string, parent: string): this {
    const requestId = `scope-request-${this.#scopeRequests.size + 1}`;
    this.#scopeRequests.set(scopeId, requestId);
    return this.add('CancellationScopeRequested', { scope_id: scopeId, parent_scope_id: parent, request_id: requestId });
  }

  /** Native passes a cancellation on, when it is requested or delivered, to every scope below that no shield protects. */
  #propagate(from: string): void {
    if (!this.#whole) {
      return;
    }
    for (const { event_type: type, payload } of [...this.events]) {
      const scopeId = String(payload['scope_id']);
      if (type === 'CancellationScopeOpened' && payload['parent_scope_id'] === from && payload['shield_parent'] !== true) {
        if (!this.#scopeRequests.has(scopeId)) {
          this.propagateScopeRequest(scopeId, from);
        }
        this.#propagate(scopeId);
      }
    }
  }

  /** What is still open when the run closes: Native cancels the activities, then the timers. */
  #closeOpen(): void {
    if (!this.#whole) {
      return;
    }
    const open = [...this.#commands].filter(([sequence]) => !this.#settled(sequence));
    for (const [sequence, command] of open) {
      if (command['type'] === 'schedule_activity') {
        this.cancelActivity(sequence);
      }
    }
    for (const [sequence, command] of open) {
      if (command['type'] === 'start_timer') {
        this.cancelTimer(sequence);
      }
    }
  }

  /** A command from outside cancels or terminates the run. */
  closeByCommand(type: 'WorkflowCancelled' | 'WorkflowTerminated', reason: string | null): this {
    this.add(type === 'WorkflowCancelled' ? 'CancelRequested' : 'TerminateRequested', { reason });
    return this.close(type, reason);
  }

  /** Closes the run as cancelled or terminated. */
  close(type: 'WorkflowCancelled' | 'WorkflowTerminated', reason: string | null): this {
    this.#closeOpen();
    const word = type === 'WorkflowCancelled' ? 'cancelled' : 'terminated';
    return this.add(type, { closed_reason: word, reason, message: `Workflow ${word}${reason === null ? '.' : `: ${reason}`}` });
  }

  /** Closes the run with its own end, or as cancelled once its cancellation was requested. */
  #end(type: 'WorkflowCompleted' | 'WorkflowFailed', payload: Record<string, unknown>): void {
    if (this.#whole && this.runCancellation !== null) {
      this.close('WorkflowCancelled', 'Cooperative cancellation completed.');
      return;
    }
    this.#closeOpen();
    this.add(type, payload);
  }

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
    return [...this.#conditions].filter(([, condition]) => condition.open).at(-1)?.[0];
  }

  /** With each signal it applies, Native closes the latest open condition wait, and the others of its `ctx.all()`. */
  #closeLatestCondition(extra: Record<string, unknown>): void {
    const open = [...this.#conditions].filter(([, condition]) => condition.open).map(([sequence]) => sequence);
    const latest = Math.max(...open);
    const group = this.#allGroup(latest);
    for (const sequence of open) {
      if (sequence === latest || (group !== undefined && this.#allGroup(sequence) === group)) {
        this.#closeCondition(sequence, extra);
      }
    }
  }

  /** The outermost `ctx.all()` around a condition wait that is in no race. */
  #allGroup(sequence: number): unknown {
    const path = (this.#commands.get(sequence)?.['parallel_group_path'] ?? []) as Record<string, unknown>[];
    return path.some((group) => 'selection_member_key' in group) ? undefined : path[0]?.['parallel_group_id'];
  }

  #closeCondition(sequence: number, extra: Record<string, unknown>): void {
    const condition = this.#conditions.get(sequence);
    if (condition === undefined) {
      return;
    }
    condition.open = false;
    this.add('ConditionWaitSatisfied', { sequence, condition_wait_id: condition.waitId, ...extra });
    this.#conditionWins(sequence);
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
    const messageSequence = ++this.#messageSequence;
    const received: Received = { signalId, name, waitId, args, claimed: false, messageSequence };
    this.#received.push(received);
    this.add('SignalReceived', {
      signal_id: signalId,
      signal_name: name,
      signal_wait_id: waitId,
      arguments: this.#encode(args),
      command: { message_sequence: messageSequence },
    });
    return { kind: 'signal', signalId };
  }

  /**
   * A producer appended a message to stream `stream`: Native delivers it as
   * its reserved signal, the payload envelope holding the arguments.
   */
  message(stream: string, messageId: string, position: number, args: unknown[] = []): TaskClaim {
    return this.signal(MESSAGE_STREAM_SIGNAL, [
      {
        schema: 'durable-workflow.v2.message-stream.message',
        stream_name: stream,
        message_id: messageId,
        position,
        payload_envelope: { codec: 'test', blob: args },
      },
    ]);
  }

  /** Native delivers a continued run's cursor checkpoint for `stream`. */
  streamCheckpoint(stream: string, through: number): TaskClaim {
    return this.signal(MESSAGE_STREAM_SIGNAL, [
      { schema: 'durable-workflow.v2.message-stream.cursor', stream_name: stream, through_position: through },
    ]);
  }

  /** Native applies the claimed signal when the task that handles it completes. */
  #applySignal(signalId: string): void {
    const received = this.#received.find((entry) => entry.signalId === signalId);
    if (received === undefined || received.claimed) {
      return;
    }
    received.claimed = true;
    const previous = this.#messageCursor;
    this.#messageCursor = Math.max(previous, received.messageSequence);
    this.add('MessageCursorAdvanced', { stream_key: 'instance:test', previous_position: previous, new_position: this.#messageCursor });
    if (received.name === MESSAGE_STREAM_SIGNAL) {
      // Native records no SignalApplied for its reserved signal: the
      // conditions it satisfies name it.
      this.#closeLatestCondition({ workflow_signal_id: signalId, signal_name: MESSAGE_STREAM_SIGNAL });
      return;
    }
    let bound: number | undefined;
    for (const [sequence, wait] of this.#signalWaits) {
      if (wait.waitId === received.waitId && !wait.applied) {
        wait.applied = true;
        bound = sequence;
        if (wait.timed) {
          this.add('TimerCancelled', { sequence, timer_kind: 'signal_timeout', signal_wait_id: wait.waitId });
        }
      }
    }
    const value = received.args.length === 1 ? received.args[0] : received.args.length === 0 ? true : received.args;
    this.add('SignalApplied', {
      signal_id: signalId,
      signal_name: received.name,
      signal_wait_id: received.waitId,
      value: this.#encode(value),
      ...(bound === undefined ? {} : { sequence: bound }),
    });
    if (bound !== undefined) {
      const command = this.#commands.get(bound) ?? {};
      if (command['parallel_group_mode'] === 'select' && !this.#resolved.has(String(command['parallel_group_id']))) {
        this.resolve(bound);
      }
    }
    this.#closeLatestCondition({ workflow_signal_id: signalId });
  }

  /** A timed signal wait's timeout fires first. */
  signalTimeout(sequence: number): this {
    const wait = this.#signalWaits.get(sequence);
    if (wait === undefined || !wait.timed) {
      throw new Error(`no timed signal wait at sequence ${sequence}`);
    }
    wait.applied = true;
    return this.add('TimerFired', { sequence, timer_kind: 'signal_timeout', signal_wait_id: wait.waitId, signal_name: wait.name });
  }

  /** An update arrives. Returns the claim of the task Native leases for it. */
  update(name: string, args: unknown[] = []): TaskClaim {
    const updateId = `update-${++this.#ids}`;
    this.#updates.set(updateId, { name, args });
    this.add('UpdateAccepted', { update_id: updateId, update_name: name, arguments: this.#encode(args) });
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
    this.add('TimerFired', { sequence, timer_kind: 'condition_timeout', condition_wait_id: condition.waitId });
    this.#conditionWins(sequence);
    return this;
  }

  childCompleted(sequence: number, result: unknown): this {
    return this.add('ChildRunCompleted', { sequence, output: result });
  }

  childFailed(sequence: number, message: string, exceptionType: string): this {
    return this.add('ChildRunFailed', { sequence, message, exception_type: exceptionType, non_retryable: true });
  }

  /** What Native records about a service operation call with its admission and with its outcome. */
  serviceCall(sequence: number): Record<string, unknown> {
    const command = this.#scheduled(sequence);
    return {
      sequence,
      service_call_id: `call-${String(sequence)}`,
      ...Object.fromEntries(['endpoint_name', 'service_name', 'operation_name', 'wait_for'].map((field) => [field, command[field]])),
      operation_mode: command['mode_override'],
      linked_workflow_instance_id: 'target-1',
      service_call: { namespace: command['namespace'] ?? 'default', caller_namespace: 'default' },
    };
  }

  /** The end of a service operation call. */
  serviceCallEnded(sequence: number, outcome: 'Completed' | 'Failed' | 'Cancelled', fields: Record<string, unknown> = {}): this {
    return this.add(`ServiceCall${outcome}`, { ...this.serviceCall(sequence), status: outcome.toLowerCase(), ...fields });
  }

  /** Records the steps one task sent, as Native would. */
  record(steps: readonly Step[]): this {
    const applications = this.#applications;
    this.#applications = [];
    for (const apply of applications) {
      apply();
    }
    const expanded: Step[] = [];
    for (const step of steps) {
      if (step.kind === 'route' && step.route === 'cancellation-scopes/checkpoint') {
        // A checkpoint recorded its commands ahead of the completion.
        for (const entry of step.commands) {
          expanded.push({ kind: 'command', sequence: entry.sequence, command: entry.command });
        }
      } else {
        expanded.push(step);
      }
    }
    for (const step of expanded) {
      if (step.kind === 'route') {
        if (step.route === 'cancellation-scopes/open') {
          this.add('CancellationScopeOpened', {
            sequence: step.sequence,
            scope_id: step.scope_id,
            parent_scope_id: step.parent_scope_id,
            shield_parent: step.shield_parent,
          });
        } else if (step.route === 'cancellation-scopes/deliver') {
          const boundary = {
            sequence: step.sequence,
            call_kind: step.call_kind,
            sequence_span: step.sequence_span ?? 1,
            ...(step.operation_sequence === undefined ? {} : { operation_sequence: step.operation_sequence }),
            operation_sequence_span: step.operation_sequence_span ?? 1,
          };
          this.add('CancellationScopeDeliveryPrepared', { scope_id: step.scope_id, request_id: this.#scopeRequests.get(step.scope_id), ...boundary });
          this.#fence(boundary, { scope_id: step.scope_id });
          this.add('CancellationScopeDelivered', { scope_id: step.scope_id, request_id: this.#scopeRequests.get(step.scope_id), ...boundary });
          this.#propagate(step.scope_id);
        } else if (step.route === 'deliver-cancellation') {
          // Native fences the boundary before it records the delivery.
          this.#fence({ sequence: step.sequence, call_kind: step.call_kind, sequence_span: step.sequence_span ?? 1 }, null);
          this.add('CooperativeCancellationDelivered', {
            workflow_command_id: this.runCancellation,
            sequence: step.sequence,
            call_kind: step.call_kind,
            sequence_span: step.sequence_span ?? 1,
            ...(step.operation_sequence === undefined ? {} : { operation_sequence: step.operation_sequence }),
            operation_sequence_span: step.operation_sequence_span ?? 1,
          });
          this.#propagate('root');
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
        case 'request_scope_cancellation': {
          const scopeId = String(command['scope_id']);
          const existing = this.#scopeRequests.get(scopeId);
          const requestId = existing ?? `scope-request-${this.#scopeRequests.size + 1}`;
          if (existing === undefined) {
            this.#scopeRequests.set(scopeId, requestId);
            this.add('CancellationScopeRequested', { scope_id: scopeId, request_id: requestId });
          }
          this.add('ScopeCancellationRequested', {
            sequence,
            scope_id: scopeId,
            request_outcome: existing === undefined ? 'accepted' : 'existing',
            request_id: requestId,
            reason: command['reason'] ?? null,
          });
          break;
        }
        case 'cancel_selection_operation': {
          const loser = Number(command['member_base_sequence']);
          if (this.events.some((event) => OPERATION_OUTCOMES.has(event.event_type) && event.payload['sequence'] === loser)) {
            // The Server records nothing for a loser that has already ended.
            break;
          }
          if (this.#whole) {
            this.#fence({ sequence: loser, call_kind: 'parallel', sequence_span: Number(command['member_size'] ?? 1) }, null);
          }
          this.add('SelectionOperationCancelled', { ...command });
          break;
        }
        case 'open_signal_wait': {
          let waitId = `wait-${String(sequence)}`;
          const buffered = this.#received.find(
            (entry) => entry.name === command['signal_name'] && !entry.claimed && entry.waitId.startsWith('signal-command:'),
          );
          if (buffered !== undefined) {
            waitId = buffered.waitId;
          }
          const timeout = command['timeout_seconds'];
          this.#signalWaits.set(sequence as number, { name: String(command['signal_name']), waitId, applied: false, timed: timeout !== undefined });
          this.#commands.set(sequence as number, command);
          this.add('SignalWaitOpened', {
            sequence,
            signal_name: command['signal_name'],
            signal_wait_id: waitId,
            ...(timeout === undefined ? {} : { timeout_seconds: timeout }),
            ...frame(command),
            ...scoped(command),
          });
          if (typeof timeout === 'number') {
            this.add('TimerScheduled', {
              sequence,
              timer_kind: 'signal_timeout',
              signal_wait_id: waitId,
              signal_name: command['signal_name'],
              delay_seconds: timeout,
              fire_at: new Date(this.now + timeout * 1000).toISOString(),
            });
          }
          break;
        }
        case 'open_condition_wait': {
          const waitId = `condition-${String(sequence)}`;
          for (const [open, condition] of this.#conditions) {
            if (condition.open && this.#commands.get(open)?.['condition_wait_occurrence_id'] === command['condition_wait_occurrence_id']) {
              // Native ignores the command and records nothing.
              throw new Error(`the condition ${String(command['condition_key'])} is still open at sequence ${open}`);
            }
          }
          const timeout = command['timeout_seconds'];
          const occurrence = String(command['condition_wait_occurrence_id']);
          const earlier = this.#deadlines.get(occurrence);
          const fixed = command['deadline_policy'] === 'occurrence';
          if (earlier !== undefined && (earlier.fixed !== fixed || (!fixed && command['parallel_group_path'] !== undefined && earlier.timeout !== timeout))) {
            throw new Error(`development_parallel_group_unqualified: the condition ${String(command['condition_key'])} opened again with another time limit`);
          }
          const due = fixed && earlier !== undefined ? earlier.due : this.now + Number(timeout ?? 0) * 1000;
          this.#deadlines.set(occurrence, { due, fixed, timeout });
          this.#conditions.set(sequence as number, { waitId, timed: timeout !== undefined, open: true });
          this.#commands.set(sequence as number, command);
          this.add('ConditionWaitOpened', {
            sequence,
            condition_wait_id: waitId,
            condition_key: command['condition_key'],
            condition_definition_fingerprint: command['condition_definition_fingerprint'],
            condition_wait_occurrence_id: command['condition_wait_occurrence_id'],
            ...(timeout === undefined ? {} : { timeout_seconds: timeout }),
            ...(fixed
              ? {
                  deadline_policy: 'occurrence',
                  condition_wait_timeout_budget_seconds: command['condition_wait_timeout_budget_seconds'],
                  occurrence_deadline_at: new Date(due).toISOString(),
                }
              : {}),
            ...frame(command),
            ...scoped(command),
          });
          if (typeof timeout === 'number') {
            this.add('TimerScheduled', {
              sequence,
              timer_kind: 'condition_timeout',
              condition_wait_id: waitId,
              delay_seconds: timeout,
              fire_at: new Date(due).toISOString(),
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
            this.add('UpdateApplied', { update_id: updateId, update_name: update?.name, sequence, arguments: this.#encode(update?.args ?? []) });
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
            ...scoped(command),
          });
          this.childScheduled(sequence as number);
          break;
        case 'start_service_operation': {
          this.#commands.set(sequence as number, command);
          const refused = this.refusesService(command);
          this.add(refused ? 'ServiceCallFailed' : 'ServiceCallStarted', {
            ...this.serviceCall(sequence as number),
            status: refused ? 'failed' : 'started',
            outcome: refused ? 'rejected_not_found' : 'accepted',
            ...(refused ? { exception_type: 'unknown_target', message: 'no such operation' } : {}),
          });
          break;
        }
        case 'record_side_effect':
          this.add('SideEffectRecorded', { sequence, result: command['result'] });
          break;
        case 'signal_external_workflow': {
          // Native delivers the signal in the completion and records the
          // outcome beside the request, at the same sequence.
          const target = {
            sequence,
            target_workflow_instance_id: command['workflow_id'],
            signal_name: command['signal_name'],
            request_id: `workflow-signal:run-1:${String(sequence)}`,
          };
          this.add('ExternalSignalRequested', { ...target, target_workflow_run_id: command['run_id'] ?? null, arguments: command['arguments'], payload_codec: 'avro' });
          const failure = this.externalSignal(command);
          if (failure === null) {
            this.add('ExternalSignalDelivered', {
              ...target,
              target_workflow_run_id: command['run_id'] ?? 'target-run-1',
              outcome: 'delivered',
              target_command_id: `target-command-${String(sequence)}`,
              target_signal_id: `target-signal-${String(sequence)}`,
              retained: false,
            });
          } else {
            this.add('ExternalSignalFailed', { ...target, target_workflow_run_id: null, outcome: failure.outcome, reason: failure.reason, message: failure.message ?? failure.reason });
          }
          break;
        }
        case 'upsert_memo':
          this.add('MemoUpserted', { sequence, entries: command['entries'] });
          break;
        case 'upsert_search_attributes':
          this.add('SearchAttributesUpserted', { sequence, attributes: command['attributes'], attribute_types: command['attribute_types'] ?? null });
          break;
        case 'record_local_activity':
          this.#recordLocal(sequence as number, command);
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
          this.#closeOpen();
          this.add('WorkflowContinuedAsNew', {
            sequence,
            continued_to_run_id: this.nextRunId,
            closed_reason: 'continued',
            ...(command['target_build'] === undefined ? {} : { build_transition: { resolution: command['target_build'] } }),
          });
          break;
        case 'complete_workflow':
          if (this.timeoutCleanup) {
            this.add('WorkflowTimedOut', { timeout_cleanup: { outcome: 'completed', timeout_kind: 'execution' } });
          } else {
            this.#end('WorkflowCompleted', { output: command['result'] });
          }
          break;
        case 'fail_workflow':
          if (this.timeoutCleanup) {
            // Only the escaped interruption marker means the cleanup completed.
            const marker = (command['failure'] as Record<string, unknown> | undefined)?.['interruption'];
            this.add('WorkflowTimedOut', { timeout_cleanup: { outcome: marker === 'timeout_cleanup' ? 'completed' : 'failed', timeout_kind: 'execution' } });
          } else {
            this.#end('WorkflowFailed', { message: command['message'], exception_type: command['exception_type'], non_retryable: command['non_retryable'] === true, exception: command['exception'] });
          }
          break;
        default:
          throw new Error(`the test Server does not record ${command.type}`);
      }
    }
    return this;
  }

  /**
   * A local activity's report, recorded as Native's record_local_activity
   * writes it: the schedule, each attempt's start, heartbeats and retry, and
   * the terminal event, all marked execution_mode local.
   */
  #recordLocal(sequence: number, command: Record<string, unknown>): void {
    this.#commands.set(sequence, command);
    const base = {
      execution_mode: 'local',
      local_activity: true,
      activity_execution_id: `local-${sequence}`,
      activity_class: command['activity_type'],
      activity_type: command['activity_type'],
      sequence,
    };
    this.add('ActivityScheduled', { ...base, activity: { status: 'pending', execution_mode: 'local', retry_policy: command['retry_policy'] ?? null } });
    const attempts = command['attempts'] as Array<Record<string, unknown>>;
    attempts.forEach((attempt, index) => {
      const identity = { activity_attempt_id: `attempt-${sequence}-${index + 1}`, worker_attempt_id: attempt['attempt_id'] ?? null, attempt_number: attempt['attempt_number'] };
      this.add('ActivityStarted', { ...base, ...identity });
      for (const beat of (attempt['heartbeats'] as Array<Record<string, unknown>> | undefined) ?? []) {
        this.add('ActivityHeartbeatRecorded', { ...base, ...identity, ...(beat['details'] === undefined ? {} : { progress: beat['details'] }) });
      }
      if (index < attempts.length - 1) {
        this.add('ActivityRetryScheduled', {
          ...base,
          ...identity,
          retry_after_attempt: attempt['attempt_number'],
          message: attempt['message'],
          exception_type: attempt['exception_type'] ?? null,
          retry_reason: attempt['retry_reason'],
          retry_backoff_seconds: attempt['backoff_seconds'] ?? 0,
        });
      }
    });
    switch (command['outcome']) {
      case 'completed':
        this.add('ActivityCompleted', { ...base, result: command['result'], payload_codec: 'avro' });
        break;
      case 'timed_out':
        this.add('ActivityTimedOut', {
          ...base,
          failure_id: `failure-${sequence}`,
          failure_category: 'timeout',
          timeout_kind: command['timeout_kind'],
          message: command['message'],
          exception_class: command['exception_type'] ?? null,
          activity: { exception: JSON.stringify({ message: command['message'] }) },
        });
        break;
      default:
        this.add('ActivityFailed', {
          ...base,
          failure_id: `failure-${sequence}`,
          failure_category: 'application',
          message: command['message'],
          exception_type: command['exception_type'] ?? null,
          non_retryable: command['non_retryable'] === true,
          ...(command['failure_details'] === undefined ? {} : { exception: { details: command['failure_details'], details_payload_codec: 'avro' } }),
          activity: { exception: JSON.stringify({ message: command['message'] }) },
        });
        break;
    }
  }

  /** The fences a delivery records for its boundary's open activities and timers. */
  #fence(boundary: { sequence: number; call_kind: string; sequence_span: number }, scope: Record<string, unknown> | null): void {
    const span = boundary.call_kind === 'parallel' ? boundary.sequence_span : boundary.call_kind === 'selection_handle' ? 0 : 1;
    for (let sequence = boundary.sequence; sequence < boundary.sequence + span; sequence++) {
      const command = this.#commands.get(sequence);
      if (command === undefined || this.#settled(sequence)) {
        continue;
      }
      const block = scope === null ? {} : { cancellation_scope: scope };
      if (command['type'] === 'schedule_activity') {
        this.add('ActivityCancelled', { sequence, activity_type: command['activity_type'], ...frame(command), ...block });
      } else if (command['type'] === 'start_timer') {
        this.add('TimerCancelled', { sequence, delay_seconds: command['delay_seconds'], ...frame(command), ...block });
      }
    }
  }

  #settled(sequence: number): boolean {
    return this.events.some(
      (event) =>
        event.payload['sequence'] === sequence &&
        ['ActivityCompleted', 'ActivityFailed', 'ActivityTimedOut', 'ActivityCancelled', 'TimerFired', 'TimerCancelled'].includes(event.event_type),
    );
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

  fail(sequence: number, message: string, fields: Record<string, unknown> = {}): this {
    const command = this.#scheduled(sequence);
    return this.add('ActivityFailed', { sequence, activity_type: command['activity_type'], message, ...frame(command), ...fields });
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

  /** Whether a selection has its winner. */
  resolved(groupId: string): boolean {
    return this.#resolved.has(groupId);
  }

  /** A condition wait that ends, also at its timeout, wins the selection it is in. */
  #conditionWins(sequence: number): void {
    const command = this.#commands.get(sequence) ?? {};
    if (this.#whole && command['parallel_group_mode'] === 'select' && !this.resolved(String(command['parallel_group_id']))) {
      this.resolve(sequence);
    }
  }

  /** Records SelectionResolved for the member scheduled at `sequence`. */
  resolve(sequence: number, outcome: 'completed' | 'failed' = 'completed'): this {
    const command = this.#scheduled(sequence);
    // A child-group member's leaf names its selection in the first path frame.
    const path = command['parallel_group_path'];
    const selection = command['parallel_group_mode'] === 'select' || !Array.isArray(path) ? command : (path[0] as Record<string, unknown>);
    this.#resolved.add(String(selection['parallel_group_id']));
    return this.add('SelectionResolved', {
      selection_group_id: selection['parallel_group_id'],
      member_key: selection['selection_member_key'],
      member_index: selection['selection_member_index'],
      operation_kind: selection['selection_member_kind'],
      outcome,
    });
  }

}
