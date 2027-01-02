// Workflow tasks: replays a run's history, runs its workflow code, and sends
// the steps that follow.

import { CodecError } from '../codec/errors.ts';
import { ExternalPayloadError } from '../transport/external-payload.ts';
import { segment, ServerError } from '../transport/http.ts';
import { decodeArguments, fromEnvelope } from '../transport/payload.ts';
import { wellFormed } from '../workflow/snapshot.ts';
import { type ChangedArguments, changedPaths, changedStep } from '../workflow/argument-comparison.ts';
import { provedStart } from '../workflow/clock.ts';
import { type ActivationResult, OutdatedRunError, WorkflowRun } from '../workflow/engine.ts';
import { HistoryPayloadError, type RefusalKind, WorkflowShapeError } from '../workflow/errors.ts';
import { type HistoryEvent, isRecordEvent } from '../workflow/protocol.ts';
import type { WorkflowDefinition } from '../workflow/references.ts';
import { TERMINAL_RUN_STATUSES } from '../workflow/sticky.ts';
import { registrationLost, undelivered } from './answers.ts';
import { REQUEST_TIMEOUT_MS, resolvePayloads, type WorkerContext } from './context.ts';
import { type LocalActivities, LocalClaimLost } from './local-activities.ts';
import type { WarmRuns } from './warm-runs.ts';
import { TaskRoutes } from './task-routes.ts';
import { offloadSteps, toWireCommands, UnsendableStep } from './wire.ts';
import { UnhandledWorkflowRejection, type WorkflowCode } from './workflow-code.ts';

export interface WorkflowTask {
  task_id: string;
  /** When the run started, for `ctx.now()`. Absent when the Server can't prove it. */
  replay_clock?: unknown;
  workflow_command_id?: string | null;
  workflow_id: string;
  run_id: string;
  workflow_type: string;
  workflow_task_attempt: number;
  lease_owner: string;
  arguments?: unknown;
  history_events: HistoryEvent[];
  next_history_page_token?: string | null;
  /** When the Server handed out the task: the time after a condition that the task finds true. */
  started_at?: string | null;
  lease_expires_at?: string | null;
  cancellation_request?: unknown;
  total_history_events?: unknown;
  last_history_sequence?: unknown;
  history_size_bytes?: unknown;
  history_fan_out?: unknown;
  continue_as_new_recommended?: unknown;
  history_budget_pressure?: unknown;
  history_budget_pressure_dimensions?: unknown;
  sticky_replay_mode?: string | null;
  history_after_sequence?: number | null;
  history_last_sequence?: number | null;
}

/** The failure object of `POST /worker/workflow-tasks/{id}/fail`. */
interface WorkflowTaskFault {
  type: string;
  message: string;
  /**
   * What the Server judges the failure by. Without one it searches the message
   * for words such as "determinism", and the message can quote a name from the
   * workflow. Only a wait for history, which is no failure, has none.
   */
  reason: string | null;
  sequence?: number;
  /** The worker protocol version the failure report sends, when it needs a later one. */
  protocolVersion?: string;
}

/** The protocol version at which Native reads a continue-as-new target build. */
export const TARGET_BUILD_PROTOCOL_VERSION = '1.21';
/** Native's retryable refusal of a promoted target build when the task queue has none. */
const PROMOTED_BUILD_UNAVAILABLE = 'promoted_build_unavailable';
const WAITING_FOR_HISTORY = 'WorkflowTaskWaitingForHistory';
/** For how many steps the worker remembers that it warned about their arguments. */
const MAX_WARNED_ARGUMENTS = 10_000;
/** Refusals that mean this workflow task claim is no longer the current one. */
const CLAIM_LOST = new Set(['workflow_task_attempt_mismatch', 'lease_owner_mismatch', 'lease_expired', 'stale_worker_registration', 'run_closed', 'task_not_found']);

function claimLost(error: unknown): boolean {
  return error instanceof LocalClaimLost || (error instanceof ServerError && (error.status === 409 || error.status === 404) && CLAIM_LOST.has(error.reason));
}

/** Whether a refused completion means that the task isn't this worker's to report: another claim holds it, or it's already settled. */
function taskSettled(error: ServerError): boolean {
  return claimLost(error) || registrationLost(error) || error.reason === 'task_not_leased' || error.reason === 'conflicting_completion';
}

/**
 * What a task reports for a signal that it can't read. The Server then takes
 * the signal back, and the run goes on without it. Null if `error` is about
 * something else, or the workflow has recorded a step since it took the signal.
 * A signal with a large integer stays, too: a worker with `longs: 'bigint'` reads it.
 */
function unreadableSignal(error: HistoryPayloadError, events: readonly HistoryEvent[]): WorkflowTaskFault | null {
  const { signal_id: id, signal_name: name } = events.find(({ sequence }) => sequence === error.sequence)?.payload ?? {};
  const applied = events.findIndex(({ event_type: type, payload }) => type === 'SignalApplied' && payload['signal_id'] === id);
  if (error.eventType !== 'SignalReceived' || error.code === 'unsafe_integer' || applied < 0 || events.slice(applied).some(isRecordEvent)) {
    return null;
  }
  // Only this code's message never has a part of the value in it.
  const why = error.code === 'payload_envelope_unsupported' && error.cause instanceof Error ? error.cause.message : error.code;
  return {
    type: 'InvalidSignalArguments',
    message: `the arguments of the signal ${JSON.stringify(name)} (ID ${id}) can't be read: ${why}. The Server rejects the signal, and the run goes on without it`,
    reason: 'invalid_signal_arguments',
    sequence: error.sequence,
  };
}

/** The failure of a task whose workflow code the SDK refuses. No kind is a reason for which the Server takes the run for one that cannot be replayed. */
function refusalFault({ kind, message }: { readonly kind: RefusalKind; readonly message: string }): WorkflowTaskFault {
  return { type: `WorkflowRefusal:${kind}`, message, reason: kind };
}

/** What to do about a run that replay can't follow. The Server tries it again from time to time, and when a new worker registers. */
const CHANGED_CODE_ADVICE =
  'The workflow code no longer does what this run already did. Keep the old steps for such runs with ctx.patched() (https://durable-workflow.com/docs/features/versioning/) and restart the worker; the run then goes on by itself';

/** The same if only a step's arguments differ. */
const CHANGED_ARGUMENTS_ADVICE = 'Deploy workflow code that passes the recorded arguments; the run then goes on by itself';

/** Runs the workflow tasks of a worker. */
export class WorkflowTasks {
  readonly #worker: WorkerContext;
  readonly #code: WorkflowCode;
  readonly #warmRuns: WarmRuns;
  readonly #localActivities: LocalActivities;
  readonly #changedArguments: 'off' | 'warn' | 'block';
  /** The steps that `changedArguments: 'warn'` has logged, as run ID and sequence. */
  readonly #warnedArguments = new Set<string>();
  /** Workflow tasks that run now. */
  active = 0;

  constructor(worker: WorkerContext, code: WorkflowCode, warmRuns: WarmRuns, localActivities: LocalActivities, changedArguments: 'off' | 'warn' | 'block') {
    this.#worker = worker;
    this.#code = code;
    this.#warmRuns = warmRuns;
    this.#localActivities = localActivities;
    this.#changedArguments = changedArguments;
  }

  async handle(task: WorkflowTask): Promise<void> {
    this.active++;
    try {
      await this.#process(task);
    } finally {
      this.active--;
    }
  }

  async #process(task: WorkflowTask): Promise<void> {
    const definition = this.#worker.workflows.get(task.workflow_type);
    if (definition === undefined) {
      await this.#fail(task, {
        type: 'WorkflowNotRegistered',
        message: `workflow type ${task.workflow_type} is not registered on this worker`,
        reason: 'workflow_not_registered',
      });
      return;
    }
    let activated: { run: WorkflowRun; result: ActivationResult };
    let events: HistoryEvent[] = [];
    let warmRun: WorkflowRun | undefined;
    try {
      const loaded = await this.#warmRuns.load(task);
      events = loaded.events;
      warmRun = loaded.warmRun;
      const history = await this.#worker.payloads.resolve(structuredClone(events));
      await resolvePayloads(this.#worker, task, ['arguments']);
      activated = await this.#activate(definition, task, events, history, warmRun);
      warmRun = undefined;
    } catch (error) {
      warmRun?.dispose();
      if (claimLost(error)) {
        // Another attempt holds the task now (a cancellation route found
        // this claim superseded); it reports the task, so this one does not.
        this.#worker.logger.debug?.('workflow task claim was superseded', { runId: task.run_id, reason: (error as ServerError).reason });
        return;
      }
      await this.#fail(task, await this.#fault(error, events));
      return;
    }
    const { run, result } = activated;
    this.#code.reportPassedOver(run);
    if (result.outcome === 'released' || result.outcome === 'refused' || result.outcome === 'nondeterminism') {
      await this.#settleWithoutCommands(task, run, result, events);
      return;
    }
    await this.#complete(task, run, result, events);
  }

  #newRun(definition: WorkflowDefinition<readonly unknown[], unknown>, task: WorkflowTask, history: readonly HistoryEvent[]): WorkflowRun {
    const longs = this.#worker.longs;
    return new WorkflowRun(definition, {
      input: decodeArguments(task.arguments, { longs }),
      decodePayload: (payload) => fromEnvelope(payload, { longs }),
      workflowId: task.workflow_id,
      runId: task.run_id,
      startedAt: provedStart(task.replay_clock, task.run_id, history),
      logger: this.#worker.logger,
      ...(this.#changedArguments === 'off' ? {} : { onChangedArguments: (change: ChangedArguments) => this.#argumentsChanged(task, change) }),
    });
  }

  /** Warns once about a step with changed arguments, or returns the message that blocks its run. */
  #argumentsChanged(task: WorkflowTask, change: ChangedArguments): string | null {
    if (this.#changedArguments === 'block') {
      return `the arguments of ${changedStep(change)} differ from the recorded ones at ${changedPaths(change)}`;
    }
    const step = `${task.run_id}:${change.sequence}`;
    if (!this.#warnedArguments.has(step)) {
      const oldest = this.#warnedArguments.size >= MAX_WARNED_ARGUMENTS ? this.#warnedArguments.values().next().value : undefined;
      if (oldest !== undefined) {
        this.#warnedArguments.delete(oldest);
      }
      this.#warnedArguments.add(step);
      this.#worker.logger.warn?.(`the arguments of ${changedStep(change)} differ from the recorded ones; the run goes on with the recorded result`, {
        workflowId: task.workflow_id,
        runId: task.run_id,
        workflowType: task.workflow_type,
        differs: changedPaths(change),
      });
    }
    return null;
  }

  /**
   * Activates the task's warm run, or a fresh run replaying cold. A warm run
   * that cannot take this history (for example after a task retry) is
   * dropped, and the task replays cold once. Disposes the run and rethrows
   * when activation fails.
   */
  async #activate(
    definition: WorkflowDefinition<readonly unknown[], unknown>,
    task: WorkflowTask,
    rawHistory: HistoryEvent[],
    history: HistoryEvent[],
    warmRun?: WorkflowRun,
  ): Promise<{ run: WorkflowRun; result: ActivationResult }> {
    const routes = new TaskRoutes(this.#worker, this.#warmRuns, this.#localActivities, task, rawHistory, history);
    let run: WorkflowRun | undefined = warmRun;
    const workflow = { workflowType: task.workflow_type, workflowId: task.workflow_id, runId: task.run_id };
    const activate = (current: WorkflowRun): Promise<ActivationResult> => this.#code.run(current, workflow, () => current.activate(history, { startedAt: task.started_at ?? null }, routes));
    try {
      if (run !== undefined) {
        try {
          return { run, result: await activate(run) };
        } catch (error) {
          if (claimLost(error) || error instanceof UnhandledWorkflowRejection) {
            throw error;
          }
          this.#worker.logger.debug?.('warm run could not take the task; replaying cold', { runId: task.run_id, error: String(error) });
          run.dispose();
          // The warm run may have had steps recorded already; the replay must not send them again.
          await this.#warmRuns.recordedSince(task, rawHistory, history, history.length);
        }
      }
      for (;;) {
        run = this.#newRun(definition, task, history);
        try {
          return { run, result: await activate(run) };
        } catch (error) {
          // The run delivered a cancellation, which history now records; it replays from there.
          if (!(error instanceof OutdatedRunError)) {
            throw error;
          }
          run.dispose();
        }
      }
    } catch (error) {
      await run?.recordFinished();
      run?.dispose();
      throw error;
    }
  }

  /** Settles an activation that sends no commands: released, refused or nondeterministic. */
  async #settleWithoutCommands(
    task: WorkflowTask,
    run: WorkflowRun,
    result: Extract<ActivationResult, { outcome: 'released' | 'refused' | 'nondeterminism' }>,
    rawHistory: readonly HistoryEvent[],
  ): Promise<void> {
    if (result.outcome === 'released') {
      // Native released the claim while the run's cancellation waits for a
      // child or an activity; there is nothing to report.
      this.#warmRuns.remember(task, run, rawHistory);
      return;
    }
    run.dispose();
    this.#warmRuns.forget(task.run_id);
    if (result.outcome === 'refused') {
      await this.#fail(task, refusalFault(result.refusal));
      return;
    }
    // The Server holds a replay-blocked run for repair instead of retrying it.
    if (result.nondeterminism.reason === 'changed_arguments') {
      await this.#fail(task, { type: 'NondeterminismError', message: `${result.nondeterminism.message}. ${CHANGED_ARGUMENTS_ADVICE}`, reason: 'activity_identity_mismatch' });
      return;
    }
    await this.#fail(task, { type: 'NondeterminismError', message: `${result.nondeterminism.message}. ${CHANGED_CODE_ADVICE}`, reason: 'workflow_nondeterministic' });
  }

  /** Sends the activation's commands as the workflow task's completion, keeping the run warm while it stays open. */
  async #complete(
    task: WorkflowTask,
    run: WorkflowRun,
    result: Exclude<ActivationResult, { outcome: 'released' | 'refused' | 'nondeterminism' }>,
    rawHistory: readonly HistoryEvent[],
  ): Promise<void> {
    let commands: Record<string, unknown>[];
    try {
      commands = toWireCommands(task, result.steps.flatMap((step) => (step.kind === 'command' ? [step.command] : [])));
    } catch (error) {
      await run.recordFinished();
      run.dispose();
      this.#warmRuns.forget(task.run_id);
      await this.#fail(task, await this.#fault(error, rawHistory));
      return;
    }
    if (commands.length === 0 && result.outcome === 'open') {
      // The workflow waits on something history has not recorded yet. Tell
      // the Server, so it releases the claim without an empty completion.
      this.#warmRuns.remember(task, run, rawHistory);
      await this.#fail(task, { type: WAITING_FOR_HISTORY, message: 'Workflow task waiting for scheduled history.', reason: null });
      return;
    }
    const completion: Record<string, unknown> = {
      lease_owner: task.lease_owner,
      workflow_task_attempt: task.workflow_task_attempt,
      registration_token: this.#worker.token(),
      commands,
    };
    const streams = run.messageStreamProgress();
    if (streams.cursors.length > 0) {
      completion['message_stream_cursors'] = streams.cursors;
    }
    if (streams.waits.length > 0) {
      completion['message_stream_waits'] = streams.waits;
    }
    if (result.outcome === 'open' && !run.closed) {
      const stickyClaim = this.#warmRuns.completionClaim(task, rawHistory);
      if (stickyClaim !== null) {
        completion['sticky_cache'] = stickyClaim;
      }
    }
    try {
      await offloadSteps(this.#worker, completion, commands);
    } catch (error) {
      await run.recordFinished();
      run.dispose();
      this.#warmRuns.forget(task.run_id);
      if (error instanceof ExternalPayloadError || error instanceof UnsendableStep) {
        await this.#fail(task, await this.#fault(error, rawHistory));
        return;
      }
      throw error;
    }
    const targeted = commands.find((command) => command['type'] === 'continue_as_new' && command['target_build'] !== undefined);
    let answer: Record<string, unknown> | undefined;
    try {
      // Native answers a repeat of the completion it recorded as `already_completed`.
      answer = await this.#worker.claims.deliver('complete workflow task', this.#worker.claims.ends(task), { runId: task.run_id }, (signal) =>
        this.#worker.transport.request<Record<string, unknown>>('complete workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/complete`, {
          plane: 'worker',
          body: completion,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
          // Native reads a target build only at protocol 1.21 or later.
          ...(targeted === undefined ? {} : { protocolVersion: TARGET_BUILD_PROTOCOL_VERSION }),
        }),
      );
    } catch (error) {
      if (error instanceof ServerError && error.status === 413) {
        // It wasn't read, so the Server can't record the local activities in it, as it does with another one that it refuses.
        await run.recordFinished();
      }
      run.dispose();
      this.#warmRuns.forget(task.run_id);
      if (targeted?.['target_build'] === 'promoted' && error instanceof ServerError && error.status === 409 && error.reason === PROMOTED_BUILD_UNAVAILABLE) {
        // The task queue has no promoted build. Native recorded the refusal;
        // failing the task with its reason makes the task available again
        // later, as the Go SDK does.
        await this.#fail(task, {
          type: 'PromotedBuildUnavailable',
          message: 'The promoted build is unavailable for the successor workflow.',
          reason: PROMOTED_BUILD_UNAVAILABLE,
          protocolVersion: TARGET_BUILD_PROTOCOL_VERSION,
        });
        return;
      }
      if (error instanceof ServerError && error.body?.['task_status'] === 'ready') {
        // A cancellation overtook the task, or a condition's wait ended while
        // the task ran. The Server recorded nothing and offers it again.
        this.#worker.logger.debug?.('the Server took the workflow task back and offers it again', { runId: task.run_id, reason: error.body['refused_reason'] ?? error.reason });
        return;
      }
      if (error instanceof ServerError && !undelivered(error) && !taskSettled(error) && (await this.#reportRefusal(task, error))) {
        return;
      }
      throw error;
    }
    this.#localActivities.recorded(task.run_id);
    const runStatus = typeof answer?.['run_status'] === 'string' ? answer['run_status'] : null;
    if (result.outcome === 'open' && (runStatus === null || !TERMINAL_RUN_STATUSES.has(runStatus))) {
      this.#warmRuns.remember(task, run, rawHistory);
    } else {
      run.dispose();
      this.#warmRuns.forget(task.run_id);
    }
  }

  /**
   * The failure a workflow task reports for an error thrown before its
   * commands were built. A payload this worker cannot decode, or an external
   * payload whose bytes do not match its reference, is `payload_type_mismatch`
   * with the history position of the event that carries it, as Go reports;
   * the message names the codec code and the event, never the payload.
   */
  async #fault(error: unknown, events: readonly HistoryEvent[]): Promise<WorkflowTaskFault> {
    if (error instanceof WorkflowShapeError) {
      return refusalFault(error);
    }
    if (error instanceof UnhandledWorkflowRejection) {
      return { type: 'UnhandledRejection', message: error.message, reason: 'unhandled_rejection' };
    }
    if (error instanceof UnsendableStep) {
      return { type: 'PayloadEncodeFailure', message: error.message, reason: 'payload_encode_failed' };
    }
    if (error instanceof HistoryPayloadError) {
      return unreadableSignal(error, events) ?? {
        type: 'PayloadDecodeFailure',
        message: `workflow history payload could not be decoded: ${error.code} in ${error.eventType} at history sequence ${error.sequence}`,
        reason: 'payload_type_mismatch',
        sequence: error.sequence,
      };
    }
    if (error instanceof CodecError) {
      return { type: 'PayloadDecodeFailure', message: `workflow arguments could not be decoded: ${error.code}`, reason: 'payload_type_mismatch' };
    }
    if (error instanceof ExternalPayloadError) {
      if (error.code !== 'external_payload_integrity_mismatch') {
        return { type: 'ExternalPayloadFailure', message: error.message, reason: error.code };
      }
      const event = await this.#unresolvableEvent(events);
      const fault: WorkflowTaskFault = {
        type: 'ExternalPayloadFailure',
        message: `external payload failed verification: ${error.code}${event === null ? '' : ` in ${event.event_type} at history sequence ${event.sequence}`}`,
        reason: 'payload_type_mismatch',
      };
      if (event !== null) {
        fault.sequence = event.sequence;
      }
      return fault;
    }
    return { type: 'WorkflowTaskFailure', message: error instanceof Error ? error.message : String(error), reason: 'workflow_task_failure' };
  }

  /** The first history event whose external payloads do not resolve, or null. Verified payloads are cached, so only the failing one is fetched again. */
  async #unresolvableEvent(events: readonly HistoryEvent[]): Promise<HistoryEvent | null> {
    for (const event of events) {
      try {
        await this.#worker.payloads.resolve(structuredClone(event));
      } catch (error) {
        if (error instanceof ExternalPayloadError) {
          return event;
        }
        throw error;
      }
    }
    return null;
  }

  /**
   * Fails a task whose completion the Server refused. The Server recorded
   * nothing and still leases the task to this worker, so without the report
   * nobody gets the task until the lease ends, and `/debug` doesn't show why.
   * A run that is being cancelled may not have that long. False if the Server
   * refuses the report too.
   *
   * The report has a reason of its own, and the Server's is in the message: some
   * reasons, and without one some words in the message, would block the run.
   */
  async #reportRefusal(task: WorkflowTask, refusal: ServerError): Promise<boolean> {
    try {
      await this.#fail(task, { type: 'WorkflowTaskCompletionRefused', message: refusal.message, reason: 'workflow_task_completion_refused' });
      return true;
    } catch (error) {
      if (error instanceof ServerError) {
        return false;
      }
      throw error;
    }
  }

  async #fail(task: WorkflowTask, failure: WorkflowTaskFault): Promise<void> {
    // Routine: the run goes on when the event arrives.
    const level = failure.type === WAITING_FOR_HISTORY ? 'debug' : 'warn';
    this.#worker.logger[level]?.('workflow task failed', { runId: task.run_id, workflowType: task.workflow_type, ...failure });
    const report: Record<string, unknown> = wellFormed({ type: failure.type, message: failure.message === '' ? failure.type : failure.message });
    if (failure.reason !== null) {
      report['reason'] = failure.reason;
    }
    if (failure.sequence !== undefined) {
      report['sequence'] = failure.sequence;
    }
    const body = {
      lease_owner: task.lease_owner,
      workflow_task_attempt: task.workflow_task_attempt,
      registration_token: this.#worker.token(),
      failure: report,
    };
    await this.#worker.claims.deliver('fail workflow task', this.#worker.claims.ends(task), { runId: task.run_id }, async (signal, repeats) => {
      try {
        await this.#worker.transport.request('fail workflow task', `/worker/workflow-tasks/${segment(task.task_id)}/fail`, {
          plane: 'worker',
          ...(failure.protocolVersion === undefined ? {} : { protocolVersion: failure.protocolVersion }),
          body,
          signal,
          timeoutMs: REQUEST_TIMEOUT_MS,
        });
      } catch (error) {
        // The first report ended the claim, its lease did, or the Server took the task back when it refused a request of it.
        if (!claimLost(error) && !(repeats > 0 && error instanceof ServerError && error.status === 409)) {
          throw error;
        }
        this.#worker.logger.debug?.("the workflow task is no longer this worker's", { runId: task.run_id, error: String(error) });
      }
    });
  }
}
