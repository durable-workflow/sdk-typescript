// The requests that a workflow task makes before it completes.

import { utf8Length } from '../failure.ts';
import { randomUUID } from '../random.ts';
import { segment, ServerError, TransportError } from '../transport/http.ts';
import type { Command, DeliveryAnswer, HistoryBudgetFigures, HistoryEvent, LocalActivityReport, LocalActivityRequest, WorkflowTaskRoutes } from '../workflow/protocol.ts';
import { unanswered } from './answers.ts';
import { longer } from './claims.ts';
import type { WorkerContext } from './context.ts';
import { LOCAL_LEASE_MARGIN_MS, LOCAL_LEASE_RENEWAL_MS, type LocalActivities, type LocalClaim, LocalClaimLost } from './local-activities.ts';
import type { WarmRuns } from './warm-runs.ts';
import { checkSteps, offloadSteps, toWireCommands } from './wire.ts';
import type { WorkflowTask } from './workflow-tasks.ts';

/**
 * How long one of these requests may take. A cancelled scope has 30 seconds by
 * default, and they are part of them, so a lost answer must leave time for
 * another attempt.
 */
const TIMEOUT_MS = 10_000;

/** When unrecorded steps make more events, they are recorded before the next local activity. One completion may write 5,000 by default. */
const MAX_WAITING_EVENTS = 1_000;

/** What a step takes up in a completion. */
interface Size {
  /** Whether it is a local activity that has ended. Before that, its outcome is missing. */
  readonly ended: boolean;
  readonly bytes: number;
  /** About how many events it writes. */
  readonly events: number;
}

/** A local activity writes its schedule, and each attempt its start, its heartbeats and its end. Most other steps write one event. */
function eventsOf(step: Command): number {
  const attempts = (step['attempts'] ?? []) as LocalActivityReport['attempts'];
  return attempts.reduce((sum, { heartbeats }) => sum + 2 + (heartbeats?.length ?? 0), 1);
}

type Request<K extends keyof WorkflowTaskRoutes> = Parameters<NonNullable<WorkflowTaskRoutes[K]>>[0];

/** The routes of one workflow task. */
export class TaskRoutes implements WorkflowTaskRoutes {
  readonly #worker: WorkerContext;
  readonly #warmRuns: WarmRuns;
  readonly #localActivities: LocalActivities;
  readonly #task: WorkflowTask;
  /** History as the Server sent it. */
  readonly #rawHistory: HistoryEvent[];
  /** The same with every payload in place. */
  readonly #history: HistoryEvent[];
  /** The sizes of this task's steps. */
  readonly #sizes = new Map<Command, Size>();
  /**
   * When the lease was last renewed before or after a local activity. The
   * renewals while one runs don't count. So after a long one the worker always
   * asks, and starts no other on a lost claim or in a cancelled run. It also
   * asks after a checkpoint, whose answer doesn't tell of a cancellation.
   */
  #renewedBetween = Number.NEGATIVE_INFINITY;
  /** The Server's refusal of a checkpoint. It then records the local activities in it and takes the task back. */
  #refusal: ServerError | null = null;

  constructor(worker: WorkerContext, warmRuns: WarmRuns, localActivities: LocalActivities, task: WorkflowTask, rawHistory: HistoryEvent[], history: HistoryEvent[]) {
    this.#worker = worker;
    this.#warmRuns = warmRuns;
    this.#localActivities = localActivities;
    this.#task = task;
    this.#rawHistory = rawHistory;
    this.#history = history;
  }

  async openScope(request: Request<'openScope'>): Promise<{ scope_id: string }> {
    const answer = await this.#deliver('open cancellation scope', 'cancellation-scopes/open', request);
    const scopeId = answer['scope_id'];
    if (answer['opened'] !== true || typeof scopeId !== 'string' || scopeId === '' || answer['sequence'] !== request.sequence) {
      throw new TransportError('open cancellation scope', 'invalid_response', 'the Server did not confirm the scope opening');
    }
    return { scope_id: scopeId };
  }

  async checkpoint(request: Request<'checkpoint'>): Promise<void> {
    if (this.#refusal !== null) {
      throw this.#refusal;
    }
    const commands = toWireCommands(this.#task, request.commands);
    // One task can send several checkpoints from the same sequence, because
    // the answer to an update takes none. The Server refuses an ID that it
    // knows with other commands, so each has its own. A repeat keeps it.
    const body: Record<string, unknown> = { checkpoint_id: `ts:${randomUUID()}`, start_sequence: request.start_sequence, commands };
    await offloadSteps(this.#worker, body, commands);
    const answer = await this.#deliver('checkpoint scope prefix', 'cancellation-scopes/checkpoint', body).catch((error: unknown) => {
      if (error instanceof ServerError && (error.status === 409 || error.status === 422) && error.reason !== 'cancellation_requested') {
        this.#refusal = error;
      }
      throw error;
    });
    if (answer['checkpointed'] !== true) {
      throw new TransportError('checkpoint scope prefix', 'invalid_response', 'the Server did not confirm the scope prefix checkpoint');
    }
    this.#localActivities.recorded(this.#task.run_id, Number(answer['next_sequence']));
    this.#renewedBetween = Number.NEGATIVE_INFINITY;
  }

  async deliverScope(request: Request<'deliverScope'>): Promise<DeliveryAnswer> {
    // The Server then also records when the cleanup time really ends. The deadline in history can be a year away.
    const body = { ...request, accepts_cleanup_ends_at: true };
    let reason: unknown;
    try {
      await this.#deliver('prepare scope delivery', 'cancellation-scopes/prepare', body);
      const answer = await this.#deliver('deliver scope cancellation', 'cancellation-scopes/deliver', body);
      if (answer['delivered'] === true) {
        return { delivered: true };
      }
      reason = answer['reason'];
    } catch (error) {
      if (!(error instanceof ServerError && error.status === 409 && error.reason === 'cancellation_scope_child_completion_not_established')) {
        throw error;
      }
      reason = error.reason;
    }
    // The Server gives the run its next task once the scope's steps have stopped.
    this.#worker.logger.debug?.('scope delivery is waiting', { runId: this.#task.run_id, scopeId: request.scope_id, reason });
    return { delivered: false };
  }

  async deliverRunCancellation(request: Request<'deliverRunCancellation'>): Promise<DeliveryAnswer> {
    const answer = await this.#deliver('deliver run cancellation', 'deliver-cancellation', request);
    return { delivered: answer['delivered'] === true };
  }

  async runLocalActivity(request: LocalActivityRequest, unrecorded: readonly Command[], record: () => Promise<void>): Promise<LocalActivityReport | null> {
    // The task fails with a step that can't be sent. What runs after such a step couldn't be recorded.
    const { bytes, events } = await this.#checked(unrecorded);
    if (bytes > this.#worker.payloads.limits.requestBytes || events > MAX_WAITING_EVENTS) {
      // Together with the activity's report they could outgrow the completion, or wait for a storage that is away.
      await record();
    }
    const claim: LocalClaim = {
      renew: async () => {
        const cancelled = await this.#renew(); // also once the run was cancelled: a shielded activity goes on
        claim.cancelled ||= cancelled;
      },
      renewIfDue: async () => {
        if (performance.now() - this.#renewedBetween >= LOCAL_LEASE_RENEWAL_MS) {
          this.#renewedBetween = performance.now();
          await claim.renew();
        }
      },
      cancelled: false,
      stops: () => claim.cancelled && request.shielded !== true,
    };
    const report = await this.#localActivities.run(this.#task, request, claim);
    return report !== null && claim.cancelled ? { ...report, cancelled: true } : report;
  }

  /** Checks the steps that are new or have ended since the last local activity, and returns the size of all. */
  async #checked(steps: readonly Command[]): Promise<Omit<Size, 'ended'>> {
    const ended = (step: Command): boolean => step['outcome'] !== undefined;
    const added = steps.filter((step) => this.#sizes.get(step)?.ended !== ended(step));
    const commands = toWireCommands(this.#task, added);
    await checkSteps(this.#worker, commands);
    added.forEach((step, index) => this.#sizes.set(step, { ended: ended(step), bytes: utf8Length(JSON.stringify(commands[index])), events: eventsOf(step) }));
    const sizes = steps.map((step) => this.#sizes.get(step) as Size);
    return { bytes: sizes.reduce((sum, { bytes }) => sum + bytes, 0), events: sizes.reduce((sum, { events }) => sum + events, 0) };
  }

  historyBudget(): HistoryBudgetFigures {
    const task = this.#task;
    return {
      total_history_events: task.total_history_events,
      last_history_sequence: task.last_history_sequence,
      history_size_bytes: task.history_size_bytes,
      history_fan_out: task.history_fan_out,
      continue_as_new_recommended: task.continue_as_new_recommended,
      history_budget_pressure: task.history_budget_pressure,
      history_budget_pressure_dimensions: task.history_budget_pressure_dimensions,
    };
  }

  recordedSince(known: number): Promise<HistoryEvent[]> {
    return this.#warmRuns.recordedSince(this.#task, this.#rawHistory, this.#history, known);
  }

  /**
   * Renews the task's lease, and returns whether the run was cancelled after
   * the task was handed out. A refusal ends the claim. Without an answer, the
   * local activity goes on while the lease lasts that was confirmed last.
   */
  async #renew(): Promise<boolean> {
    let answer: Record<string, unknown>;
    const { claims } = this.#worker;
    const sentAt = performance.now();
    const ends = claims.ends(this.#task) - LOCAL_LEASE_MARGIN_MS;
    try {
      answer = await this.#send('heartbeat workflow task', 'heartbeat', {}, Math.min(TIMEOUT_MS, Math.max(Math.round(ends - sentAt), LOCAL_LEASE_MARGIN_MS)));
    } catch (error) {
      if (unanswered(error) && performance.now() < ends) {
        return false;
      }
      throw new LocalClaimLost(`the workflow task lease could not be renewed: ${error instanceof Error ? error.message : String(error)}`);
    }
    if (answer['renewed'] !== true) {
      throw new LocalClaimLost('the Server did not renew the workflow task lease');
    }
    claims.hold(this.#task, sentAt, answer['lease_expires_at'], answer['server_time']);
    return (answer['cancellation_request'] ?? null) !== null && (this.#task.cancellation_request ?? null) === null;
  }

  /**
   * Sends a request until the Server answers it or the lease ends. The Server
   * records a repeat once. Without the repeat the task would start again, and
   * with it the local activities that it ran.
   */
  #deliver(operation: string, path: string, body: Record<string, unknown>): Promise<Record<string, unknown>> {
    const { claims } = this.#worker;
    return claims.deliver(operation, claims.ends(this.#task), { runId: this.#task.run_id }, (signal, repeats) =>
      this.#send(operation, path, body, longer(TIMEOUT_MS, repeats), signal),
    );
  }

  #send(operation: string, path: string, body: Record<string, unknown>, timeoutMs: number, signal?: AbortSignal): Promise<Record<string, unknown>> {
    const task = this.#task;
    return this.#worker.transport.request<Record<string, unknown>>(operation, `/worker/workflow-tasks/${segment(task.task_id)}/${path}`, {
      plane: 'worker',
      timeoutMs,
      body: { lease_owner: task.lease_owner, workflow_task_attempt: task.workflow_task_attempt, registration_token: this.#worker.token(), ...body },
      ...(signal === undefined ? {} : { signal }),
    });
  }
}
