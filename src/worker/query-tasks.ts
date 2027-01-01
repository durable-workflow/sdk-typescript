// Queries, and the checks of an update before the Server accepts it. Both
// replay the run and send no step.

import { classifyFailure } from '../failure.ts';
import { segment, ServerError } from '../transport/http.ts';
import { decodeArguments, fromEnvelope, type LongDecoding, type PayloadEnvelope, toEnvelope } from '../transport/payload.ts';
import { wellFormed } from '../workflow/snapshot.ts';
import { provedStart } from '../workflow/clock.ts';
import { WorkflowRun } from '../workflow/engine.ts';
import type { HistoryEvent } from '../workflow/protocol.ts';
import type { WorkflowDefinition } from '../workflow/references.ts';
import { undelivered } from './answers.ts';
import { resolvePayloads, type WorkerContext } from './context.ts';
import type { HistoryTask, WarmRuns } from './warm-runs.ts';
import { largeAnswer } from './wire.ts';
import type { WorkflowCode } from './workflow-code.ts';

export interface QueryTask extends HistoryTask {
  replay_clock?: unknown;
  query_task_id: string;
  query_task_attempt: number;
  workflow_type: string;
  query_name: string;
  query_arguments?: unknown;
  workflow_arguments?: unknown;
  lease_expires_at?: string | null;
  lease_owner?: string;
}

export interface UpdateValidationTask extends HistoryTask {
  replay_clock?: unknown;
  task_kind?: string;
  update_validation_task_id: string;
  update_validation_attempt: number;
  update_id?: string;
  workflow_type: string;
  update_name?: string;
  update_arguments?: unknown;
  workflow_arguments?: unknown;
  lease_expires_at?: string | null;
  lease_owner?: string;
  signal_name?: string;
  protected_update?: unknown;
  protected_signal?: unknown;
}

/** Validation completion refusals that mean another attempt or worker owns the task now. */
const VALIDATION_FENCED = new Set([
  'update_validation_task_not_found',
  'duplicate_update_validation_completion',
  'update_validation_task_not_leased',
  'update_validation_lease_owner_mismatch',
  'stale_update_validation_completion',
  'update_validation_lease_expired',
  'update_validator_worker_lost',
]);

const CALLER_WAITS_MS = 10_000;

function queryPath(task: QueryTask): string {
  return `/worker/query-tasks/${segment(task.query_task_id)}`;
}

function validationPath(task: UpdateValidationTask): string {
  return `/worker/update-validation-tasks/${segment(task.update_validation_task_id)}`;
}

/**
 * The run identity a query or validation task names, for `ctx.workflowId`
 * and `ctx.runId`. These tasks replay the run without a logger, so
 * `ctx.logger` writes nothing for them.
 */
function replayIdentity(task: { workflow_id?: unknown; run_id?: unknown }): { workflowId?: string; runId?: string } {
  return {
    ...(typeof task.workflow_id === 'string' ? { workflowId: task.workflow_id } : {}),
    ...(typeof task.run_id === 'string' ? { runId: task.run_id } : {}),
  };
}

/** A validation rejection for a failure of this worker rather than of the update. */
function validationWorkerFailure(message: string): Record<string, unknown> {
  return { reason: 'update_validation_worker_failed', message: message.slice(0, 4096) };
}

/**
 * Replays the run and runs the update's validator: null approves the update,
 * a failure rejects it.
 */
async function validationOutcome(
  task: UpdateValidationTask,
  run: WorkflowRun,
  history: HistoryEvent[],
  name: string,
  longs: LongDecoding,
): Promise<Record<string, unknown> | null> {
  const replayed = await run.activate(history, { readOnly: true });
  if (replayed.outcome === 'refused' || replayed.outcome === 'nondeterminism') {
    const message = replayed.outcome === 'refused' ? replayed.refusal.message : replayed.nondeterminism.message;
    return validationWorkerFailure(`the run could not be replayed for the validator: ${message}`);
  }
  let args: unknown[];
  try {
    args = decodeArguments(task.update_arguments, { longs });
  } catch (error) {
    return { message: `the update arguments could not be decoded: ${error instanceof Error ? error.message : String(error)}`.slice(0, 4096) };
  }
  return verdictFailure(run.validateUpdate(name, args), name);
}

/** The rejection a validator's verdict asks for, or null to approve the update. */
export function verdictFailure(verdict: ReturnType<WorkflowRun['validateUpdate']>, name: string): Record<string, unknown> | null {
  if (!verdict.found) {
    return validationWorkerFailure(`the workflow set no validator for update ${name}`);
  }
  if (verdict.fault !== undefined) {
    return { reason: 'update_validation_worker_failed', type: 'UpdateValidatorError', message: verdict.fault };
  }
  if (!('rejection' in verdict)) {
    return null;
  }
  const error = verdict.rejection;
  const classified = classifyFailure(error);
  const reported = classified === null ? error : classified.failure;
  const said = reported instanceof Error ? reported.message : String(reported);
  const message = said.trim() === '' ? `the validator rejected update ${name}` : said;
  let type: string | undefined;
  if (classified !== null) {
    type = classified.failure.type;
  } else if (error instanceof Error) {
    type = error.name;
  }
  return { message: message.slice(0, 4096), ...(type === undefined ? {} : { type }) };
}

/** Answers the queries of a worker's workflows, and checks their updates. */
export class QueryTasks {
  readonly #worker: WorkerContext;
  readonly #code: WorkflowCode;
  readonly #warmRuns: WarmRuns;

  constructor(worker: WorkerContext, code: WorkflowCode, warmRuns: WarmRuns) {
    this.#worker = worker;
    this.#code = code;
    this.#warmRuns = warmRuns;
  }

  /** The run a task is about, not yet replayed, and its whole history. */
  async #open(task: QueryTask | UpdateValidationTask, definition: WorkflowDefinition<readonly unknown[], unknown>, path: string, attempt: Record<string, unknown>): Promise<{ run: WorkflowRun; history: HistoryEvent[] }> {
    const longs = this.#worker.longs;
    task.history_events = await this.#warmRuns.read(task, { path: `${path}/history`, claim: { lease_owner: task.lease_owner ?? this.#worker.workerId, ...attempt } });
    await resolvePayloads(this.#worker, task, ['workflow_arguments', 'history_events']);
    const history = task.history_events;
    const run = new WorkflowRun(definition, {
      input: decodeArguments(task.workflow_arguments, { longs }),
      decodePayload: (payload) => fromEnvelope(payload, { longs }),
      ...replayIdentity(task),
      startedAt: provedStart(task.replay_clock, task.run_id, history),
    });
    return { run, history };
  }

  /** Replays the run's history into a fresh run and asks its query handler. */
  async query(task: QueryTask): Promise<void> {
    const fail = async (reason: string, message: string): Promise<void> => {
      await this.#reportQuery(task, 'fail', { failure: wellFormed({ type: 'QueryFailed', reason, message: message.slice(0, 4096) }) });
    };
    const definition = this.#worker.workflows.get(task.workflow_type);
    if (definition === undefined || !definition.queries.includes(task.query_name)) {
      await fail('rejected_unknown_query', `workflow type ${task.workflow_type} declares no query ${task.query_name}`);
      return;
    }
    const longs = this.#worker.longs;
    let run: WorkflowRun | undefined;
    try {
      await resolvePayloads(this.#worker, task, ['query_arguments']);
      const opened = await this.#open(task, definition, queryPath(task), { query_task_attempt: task.query_task_attempt });
      const replaying = opened.run;
      run = replaying;
      const workflow = { workflowType: task.workflow_type, ...replayIdentity(task) };
      const replayed = await this.#code.run(replaying, workflow, () => replaying.activate(opened.history, { readOnly: true }));
      if (replayed.outcome === 'refused' || replayed.outcome === 'nondeterminism') {
        const message = replayed.outcome === 'refused' ? replayed.refusal.message : replayed.nondeterminism.message;
        await fail('query_rejected', `the run could not be replayed for the query: ${message}`);
        return;
      }
      this.#code.reportPassedOver(run);
      const queryArguments = decodeArguments(task.query_arguments, { longs });
      const answer = await this.#code.run(replaying, workflow, () => replaying.query(task.query_name, queryArguments), true);
      if (!answer.found) {
        await fail('rejected_unknown_query', `the workflow set no handler for query ${task.query_name}`);
        return;
      }
      let envelope: PayloadEnvelope;
      try {
        envelope = toEnvelope(answer.value);
      } catch (error) {
        await fail('query_rejected', `the query result could not be encoded: ${error instanceof Error ? error.message : String(error)}`);
        return;
      }
      const refusal = largeAnswer('query', envelope);
      if (refusal !== null) {
        await fail('query_rejected', refusal);
        return;
      }
      await this.#reportQuery(task, 'complete', { result_envelope: envelope });
    } catch (error) {
      await fail('query_rejected', error instanceof Error ? error.message : String(error));
    } finally {
      run?.dispose();
    }
  }

  async #reportQuery(task: QueryTask, action: 'complete' | 'fail', fields: Record<string, unknown>): Promise<void> {
    const operation = `${action} query task`;
    const body = {
      lease_owner: task.lease_owner ?? this.#worker.workerId,
      query_task_attempt: task.query_task_attempt,
      registration_token: this.#worker.token(),
      ...fields,
    };
    try {
      await this.#worker.claims.deliver(operation, performance.now() + CALLER_WAITS_MS, { queryTaskId: task.query_task_id }, (signal) =>
        this.#worker.transport.request(operation, `${queryPath(task)}/${action}`, { plane: 'worker', body, signal, timeoutMs: CALLER_WAITS_MS }),
      );
    } catch (error) {
      if (undelivered(error)) {
        this.#worker.logger.error?.(`could not ${operation}`, { queryTaskId: task.query_task_id, error: String(error) });
        return;
      }
      if (error instanceof ServerError && (error.status === 409 || error.status === 404)) {
        this.#worker.logger.debug?.('query task was no longer leased', { queryTaskId: task.query_task_id, reason: error.reason });
        return;
      }
      throw error;
    }
  }

  /**
   * Replays the run's history into a fresh run and runs the update's
   * validator, which approves the update or rejects it before Native accepts
   * it. The handler never runs, and nothing the validator changes is kept.
   */
  async validate(task: UpdateValidationTask): Promise<void> {
    const checked = this.#validationTarget(task);
    if ('failure' in checked) {
      await this.#reportValidation(task, checked.failure);
      return;
    }
    const { definition, name } = checked;
    const longs = this.#worker.longs;
    let run: WorkflowRun | undefined;
    try {
      await resolvePayloads(this.#worker, task, ['update_arguments']);
      const opened = await this.#open(task, definition, validationPath(task), { update_validation_attempt: task.update_validation_attempt });
      const replaying = opened.run;
      run = replaying;
      const outcome = await this.#code.run(
        replaying,
        { workflowType: task.workflow_type, ...replayIdentity(task) },
        () => validationOutcome(task, replaying, opened.history, name, longs),
        true,
      );
      await this.#reportValidation(task, outcome);
    } catch (error) {
      await this.#reportValidation(task, validationWorkerFailure(error instanceof Error ? error.message : String(error)));
    } finally {
      run?.dispose();
    }
  }

  /** The workflow and update a validation task names, or the failure to reject it with when this worker cannot validate it. */
  #validationTarget(task: UpdateValidationTask): { definition: WorkflowDefinition<readonly unknown[], unknown>; name: string } | { failure: Record<string, unknown> } {
    if (task.signal_name !== undefined && task.signal_name !== null) {
      // Protected signal validation is not advertised, so this is not ours.
      return { failure: { reason: 'protected_signal_validation_failed', message: 'this worker does not validate protected signals' } };
    }
    const name = typeof task.update_name === 'string' ? task.update_name : '';
    const definition = this.#worker.workflows.get(task.workflow_type);
    if (definition === undefined || !definition.updateValidators.includes(name)) {
      return { failure: validationWorkerFailure(`workflow type ${task.workflow_type} declares no validator for update ${name}`) };
    }
    if (task.protected_update !== undefined && task.protected_update !== null) {
      return { failure: validationWorkerFailure('this worker does not read protected update arguments') };
    }
    return { definition, name };
  }

  /** Approves the update (`failure` null) or rejects it. */
  async #reportValidation(task: UpdateValidationTask, failure: Record<string, unknown> | null): Promise<void> {
    const action = failure === null ? 'approve' : 'reject';
    const operation = `${action} update validation task`;
    const body = {
      lease_owner: task.lease_owner ?? this.#worker.workerId,
      update_validation_attempt: task.update_validation_attempt,
      registration_token: this.#worker.token(),
      ...(failure === null ? {} : { failure: wellFormed(failure) }),
    };
    const fields = { taskId: task.update_validation_task_id };
    try {
      await this.#worker.claims.deliver(operation, performance.now() + CALLER_WAITS_MS, fields, (signal) =>
        this.#worker.transport.request(operation, `${validationPath(task)}/${action}`, {
          plane: 'worker',
          body,
          signal,
          timeoutMs: CALLER_WAITS_MS,
        }),
      );
    } catch (error) {
      if (undelivered(error)) {
        // Not a failure of the validator: the Server never heard its answer.
        this.#worker.logger.error?.(`could not ${operation}`, { ...fields, error: String(error) });
        return;
      }
      if (error instanceof ServerError && (error.status === 409 || error.status === 404) && VALIDATION_FENCED.has(error.reason)) {
        this.#worker.logger.debug?.('update validation task was no longer leased', { taskId: task.update_validation_task_id, reason: error.reason });
        return;
      }
      throw error;
    }
  }
}
