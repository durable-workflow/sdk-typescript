// The worker's registration: registers it, sends its heartbeats, and registers
// it again when the Server doesn't know the registration any more.

import { type CauseLimits, causeLimits } from '../failure.ts';
import { segment, ServerError, TransportError, WORKER_PROTOCOL_VERSION } from '../transport/http.ts';
import { checkServerVersion } from '../transport/version.ts';
import { SDK_IDENTITY } from '../version.ts';
import { definitionFingerprint } from '../workflow/references.ts';
import { STICKY_EXECUTION_PROTOCOL_VERSION } from '../workflow/sticky.ts';
import { WorkerIdInUseError } from './activity.ts';
import type { ActivityTasks } from './activity-tasks.ts';
import { backoff, objectBlock, registrationLost, registrationRefused, retryable } from './answers.ts';
import { HEARTBEAT_TIMEOUT_MS, REQUEST_TIMEOUT_MS, type WorkerContext } from './context.ts';
import { sha256Hex } from './digest.ts';
import { GOODBYE_AFTER_LOSS_MS, GOODBYE_TIMEOUT_MS, type SessionLeases } from './session-leases.ts';
import { type NormalizedWorkerSessionsConfig, WORKER_SESSIONS_PROTOCOL_VERSION } from './sessions.ts';
import { sleep } from './sleep.ts';
import { type TokenRefusals, tokenRefused } from './token-refusals.ts';
import type { WarmRuns } from './warm-runs.ts';
import { TARGET_BUILD_PROTOCOL_VERSION, type WorkflowTasks } from './workflow-tasks.ts';

/** What registration returned. */
export interface Registration {
  /** The worker id that registered. */
  readonly workerId: string;
  /** The token every lease request carries. */
  readonly registrationToken: string;
  /** How often the worker sends its fleet heartbeat, in seconds (10 when the Server sent no usable value). */
  readonly heartbeatIntervalSeconds: number;
}

/** TypeScript handlers take any arguments: one variadic, optional parameter. */
const VARIADIC_PARAMETERS = [
  { name: 'input', position: 0, required: false, variadic: true, default_available: false, default: null, type: '', allows_null: true },
];

const MIN_HEARTBEAT_SECONDS = 1;
/**
 * This process, as every registration and worker heartbeat names it: the
 * same for the life of the process, and another after a restart, even where
 * every process has ID 1. Without it the Server compares a held poll with
 * the registration's heartbeat time, so the worker's own heartbeat ends the
 * poll as stale.
 */
const PROCESS_METRICS = processMetrics(globalThis);

function processMetrics(host: { process?: { pid?: unknown }; performance?: { timeOrigin?: number } }): Readonly<Record<string, unknown>> {
  const pid = host.process?.pid;
  return Object.freeze({
    process_started_at: new Date(host.performance?.timeOrigin ?? Date.now()).toISOString(),
    ...(Number.isSafeInteger(pid) ? { process_id: pid } : {}),
  });
}

/** The registration capability of a worker that confirms an activity before it runs it. */
const ACTIVITY_DELIVERY = 'activity_delivery_release_v1';

/** Whether the Server only reserves an activity for a worker that confirms it. */
function reservesActivities(served: Record<string, unknown> | null): boolean {
  const delivery = objectBlock(served?.[ACTIVITY_DELIVERY]);
  return delivery?.['supported'] === true && delivery['version'] === 1;
}

/** The protocol version from which Native accepts `local_activities`. */
const LOCAL_ACTIVITIES_PROTOCOL_VERSION = '1.18';

/** Names a registration in logs without exposing its token, as the PHP SDK does. */
async function registrationLabel(token: string): Promise<string | undefined> {
  return (await sha256Hex(token))?.slice(0, 12);
}

/**
 * Stale answers in a row, each after a heartbeat the Server accepted, that
 * make the worker register again after all, so it cannot stay without work.
 */
const MAX_CONFIRMED_STALE_POLLS = 10;
const MAX_REREGISTRATION_DELAY_MS = 60_000;

/**
 * The wait before the nth registration in a row that replaces a lost one:
 * none, then 1 second doubling to a minute, less up to 20% of jitter. The PHP
 * SDK has the same schedule.
 */
function reregistrationDelay(recovery: number): number {
  if (recovery === 1) {
    return 0;
  }
  const jitter = 0.8 + 0.2 * Math.random(); // NOSONAR: retry jitter, not a security value
  return Math.round(Math.min(MAX_REREGISTRATION_DELAY_MS, 1_000 * 2 ** Math.min(recovery - 2, 6)) * jitter);
}

/** The parts of the worker that its registration speaks for. */
interface RegisteredParts {
  readonly activityTasks: ActivityTasks;
  readonly workflowTasks: WorkflowTasks;
  readonly sessionLeases: SessionLeases;
  readonly warmRuns: WarmRuns;
  readonly sessions: NormalizedWorkerSessionsConfig;
  /** Set while the worker runs with a registration. */
  readonly refusals: () => TokenRefusals | null;
  /** Stops the worker. */
  readonly stop: () => void;
}

/** Registers a worker and keeps it registered. */
export class Registrar {
  readonly #worker: WorkerContext;
  /** The options that the registration names. `workerId` is unset for a random one. */
  readonly #options: { readonly workerId?: string; readonly buildId?: string };
  readonly #parts: RegisteredParts;
  current: Registration | null = null;
  #registering: Promise<Registration> | null = null;
  reregistering: Promise<void> | null = null;
  /** The token of a registration known to be lost; it stays the current one until the worker has registered again. */
  #lostToken: string | null = null;
  /** Lost registrations replaced in a row; a heartbeat accepted a full interval after the last one resets it. */
  #recoveries = 0;
  #recoveredAt = 0;
  /** Whether the last poll was refused: accepted heartbeats alone don't show that the registration works. */
  pollRefused = false;
  /** The Server's refusal of a new registration, which ends the worker as it does at its start. */
  refusal: unknown = null;
  /** Set once another process has registered this worker's id, which ends the worker. */
  #idInUse: WorkerIdInUseError | null = null;
  /** The heartbeat that checks a registration a poll called stale. */
  #confirming: Promise<void> | null = null;
  /** Stale answers since a poll was last held or given a task. */
  #confirmedStalePolls = 0;
  /** The limits of the failure causes the Server takes, or null when it is set to take none. */
  causeLimits: CauseLimits | null = null;
  #reservesActivities = false;

  constructor(worker: WorkerContext, options: { readonly workerId?: string; readonly buildId?: string }, parts: RegisteredParts) {
    this.#worker = worker;
    this.#options = options;
    this.#parts = parts;
  }

  async register(signal: AbortSignal): Promise<Registration> {
    if (this.#registering !== null) {
      return this.#registering;
    }
    this.#registering = this.#registerUntil(signal);
    try {
      return await this.#registering;
    } finally {
      this.#registering = null;
    }
  }

  /** Registers, retrying a retryable failure with backoff until `signal` aborts. */
  async #registerUntil(signal: AbortSignal): Promise<Registration> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.#registerOnce(signal);
      } catch (error) {
        // A worker that already ran waits for its token to work again.
        if (signal.aborted || !(retryable(error) || (this.#parts.refusals() !== null && tokenRefused(error)))) {
          throw error;
        }
        this.#worker.logger.warn?.('worker registration failed; retrying', { error: String(error) });
        await sleep(backoff(attempt), signal);
        if (signal.aborted) {
          throw error;
        }
      }
    }
  }

  /** One registration request; throws what the request throws. */
  async #registerOnce(signal: AbortSignal): Promise<Registration> {
    if (this.current === null) {
      await this.#checkServer(signal);
    }
    const body = this.#body();
    const avroJson = this.#worker.workflows.size > 0 ? await this.#worker.transport.avroJsonResponsesFlag() : null;
    if (avroJson !== null) {
      (body['capabilities'] as string[]).push(avroJson);
    }
    const answer = await this.#worker.transport.request<Record<string, unknown>>('register worker', '/worker/register', {
      plane: 'worker',
      body,
      timeoutMs: REQUEST_TIMEOUT_MS,
      signal,
    });
    const token = answer['registration_token'];
    if (typeof token !== 'string' || token === '') {
      throw new TransportError('register worker', 'invalid_response', 'registration returned no registration_token');
    }
    const interval = answer['heartbeat_interval_seconds'];
    this.current = Object.freeze({
      workerId: this.#worker.workerId,
      registrationToken: token,
      heartbeatIntervalSeconds: typeof interval === 'number' && interval >= MIN_HEARTBEAT_SECONDS ? interval : 10,
    });
    const served = objectBlock(answer['server_capabilities']);
    this.causeLimits = causeLimits(served?.['activity_failure_cause_chain']);
    this.#reservesActivities = reservesActivities(served);
    this.#worker.logger.info?.('worker registered', { workerId: this.#worker.workerId, taskQueue: this.#worker.taskQueue });
    return this.current;
  }

  /**
   * Checks the version that `GET /api/cluster/info` names, once for the whole
   * worker, before its first registration, and notes what the registration
   * itself depends on.
   */
  async #checkServer(signal: AbortSignal): Promise<void> {
    let info: Record<string, unknown> = {};
    let refusal: unknown;
    try {
      info = await this.#worker.transport.request<Record<string, unknown>>('read the Server version', '/cluster/info', { plane: 'control', signal, timeoutMs: REQUEST_TIMEOUT_MS });
    } catch (error) {
      if (signal.aborted || retryable(error) || tokenRefused(error)) {
        throw error;
      }
      refusal = error;
    }
    checkServerVersion(info['version'], this.#worker.transport.endpoint, refusal);
    this.#worker.payloads.learn(info);
    this.#reservesActivities = reservesActivities(objectBlock(objectBlock(info['worker_protocol'])?.['server_capabilities']));
  }

  #body(): Record<string, unknown> {
    const stickyEnabled = this.#parts.warmRuns.enabled();
    const body: Record<string, unknown> = {
      worker_id: this.#worker.workerId,
      task_queue: this.#worker.taskQueue,
      runtime: 'typescript',
      sdk_version: SDK_IDENTITY,
      process_metrics: PROCESS_METRICS,
      supported_workflow_types: [...this.#worker.workflows.keys()],
      supported_activity_types: [...this.#worker.activities.keys()],
      capabilities: [
        'lease_registration_token',
        'parallel_group_policies',
        'query_tasks',
        'workflow_updates',
        'cooperative_cancellation',
        'activity_cancellation_acknowledgement',
        'memo_upserts',
        'typed_search_attributes',
        'worker_sessions',
        ...this.#parts.sessions.capabilities,
        ...(this.#worker.activities.size > 0 && this.#reservesActivities ? [ACTIVITY_DELIVERY] : []),
      ],
      max_concurrent_worker_sessions: this.#parts.sessions.maxConcurrentSessions,
      workflow_command_contracts: this.#commandContracts(),
      capability_manifest: {
        // A worker that runs workflows can run their local activities.
        local_activities: { supported: this.#worker.workflows.size > 0, minimum_protocol_version: LOCAL_ACTIVITIES_PROTOCOL_VERSION },
        worker_sessions: { supported: true, minimum_protocol_version: WORKER_SESSIONS_PROTOCOL_VERSION },
        sticky_execution: stickyEnabled ? { supported: true, minimum_protocol_version: STICKY_EXECUTION_PROTOCOL_VERSION } : { supported: false },
        parallel_group_policies: { supported: true, version: 1, policies: ['propagate', 'cancel_remaining', 'settle'] },
      },
    };
    if (stickyEnabled) {
      (body['capabilities'] as string[]).push('sticky_execution', 'sticky_history_suffix');
    }
    if (this.#worker.activities.size > 0) {
      // Retry attempts carry the last heartbeat details of earlier attempts
      // only for a worker that declares this.
      (body['capabilities'] as string[]).push('activity_heartbeat_resume');
    }
    if (this.validates()) {
      (body['capabilities'] as string[]).push('update_validation_tasks');
    }
    if (this.#worker.workflows.size > 0) {
      // Workflow code reads the causes of a failure as `ActivityFailure.causes`.
      // A run's cancellation may arrive while the run waits for a service operation.
      (body['capabilities'] as string[]).push('local_activities', 'activity_failure_cause_chain_reader', 'nexus_cooperative_cancellation');
      // Timeout cleanup arrives as the run's cooperative cancellation, which
      // this worker delivers, so it takes it, as the Go, PHP, Python and Rust
      // SDKs do. Native admits a start that reserves cleanup time only when
      // a live worker on its queue declares it.
      (body['capabilities'] as string[]).push('timeout_cleanup');
      // Message streams arrive as Native's reserved signal; this worker
      // receives them and reports cursors and waits with each completion.
      (body['capabilities'] as string[]).push('message_streams');
      const manifest = body['capability_manifest'] as Record<string, unknown>;
      manifest['timeout_cleanup'] = { supported: true, minimum_protocol_version: WORKER_PROTOCOL_VERSION, version: 1 };
      // Native acknowledges this entry with protocol 1.21, which the worker
      // sends only on the requests that carry a target build.
      manifest['continue_as_new_target_build'] = { supported: true, minimum_protocol_version: TARGET_BUILD_PROTOCOL_VERSION };
    }
    const fingerprints = this.#fingerprints();
    if (Object.keys(fingerprints).length > 0) {
      body['workflow_definition_fingerprints'] = fingerprints;
      // A run Native pinned to another revision reaches this worker only when
      // no worker with that revision is live. The worker refuses entry input
      // it cannot decode by failing the workflow task, never the run, and
      // replay refuses commands that differ from the history, so it declares
      // what the Go, PHP, Python and Rust workers declare.
      (body['capabilities'] as string[]).push('workflow_entry_arguments_validation');
    }
    if (this.#options.buildId !== undefined) {
      body['build_id'] = this.#options.buildId;
    }
    return body;
  }

  /** The `revision:v1:` fingerprint of each workflow type defined with a revision. */
  #fingerprints(): Record<string, string> {
    const fingerprints: Record<string, string> = {};
    for (const [name, definition] of this.#worker.workflows) {
      const fingerprint = definitionFingerprint(definition);
      if (fingerprint !== null) {
        fingerprints[name] = fingerprint;
      }
    }
    return fingerprints;
  }

  /** Whether any workflow type declares an update validator. */
  validates(): boolean {
    return [...this.#worker.workflows.values()].some((definition) => definition.updateValidators.length > 0);
  }

  /** The signals, queries and updates each workflow type declares. Native refuses undeclared ones. */
  #commandContracts(): Record<string, unknown> {
    const contracts: Record<string, unknown> = {};
    for (const [name, definition] of this.#worker.workflows) {
      contracts[name] = {
        signals: [...definition.signals],
        queries: [...definition.queries],
        query_contracts: definition.queries.map((query) => ({ name: query, parameters: VARIADIC_PARAMETERS })),
        updates: [...definition.updates],
        update_contracts: definition.updates.map((update) => ({ name: update, parameters: VARIADIC_PARAMETERS })),
        update_validators: [...definition.updateValidators],
      };
    }
    return contracts;
  }

  token(): string {
    if (this.current === null) {
      throw new Error('the worker is not registered');
    }
    return this.current.registrationToken;
  }

  /**
   * Whether a poll was answered `stale_worker_registration`, once that is
   * dealt with. The Server also answers that when it only missed heartbeats,
   * in an outage or while this process was blocked. Registering again would
   * put the activities this worker is running back in the queue, so the
   * worker sends a heartbeat first: the Server accepts it, and holds polls
   * again, as long as the registration token is still the current one.
   */
  async stale(answer: Record<string, unknown>, token: string): Promise<boolean> {
    if (answer['poll_status'] !== 'stale_worker_registration') {
      this.#confirmedStalePolls = 0;
      this.pollRefused = false;
      return false;
    }
    if (this.current?.registrationToken === token) {
      this.#confirming ??= this.#confirm((this.#worker.stopping() as AbortSignal), token).finally(() => {
        this.#confirming = null;
      });
      await this.#confirming;
    }
    return true;
  }

  async #confirm(signal: AbortSignal, token: string): Promise<void> {
    if (++this.#confirmedStalePolls <= MAX_CONFIRMED_STALE_POLLS) {
      try {
        await this.#sendHeartbeat(signal, token);
        return;
      } catch (error) {
        if (signal.aborted || retryable(error) || tokenRefused(error)) {
          throw error;
        }
      }
    }
    this.#confirmedStalePolls = 0;
    await this.reregister(signal, token);
  }

  /** The error that ends this worker because another process has its id, if one does. */
  endedByOther(): WorkerIdInUseError | null {
    return this.#idInUse;
  }

  /**
   * Stops the worker when the Server refuses the heartbeat of its current
   * registration because another process has registered the same id. If both
   * registered again, they would take the id and the workflow tasks from each
   * other without end. The running activities get the usual grace period, and
   * the Server still takes their outcomes. A random id is this worker's alone:
   * only a registration of its own whose answer was lost can have replaced
   * this one, so it registers again.
   */
  #checkIdInUse(error: unknown, token: string): void {
    if (this.#options.workerId === undefined || this.#idInUse !== null || this.current?.registrationToken !== token) {
      return;
    }
    if (token === this.#lostToken) {
      // This worker is replacing that registration itself. The Server may already have the new one.
      return;
    }
    if (!(error instanceof ServerError) || error.reason !== 'lease_credential_mismatch') {
      return;
    }
    this.#idInUse = new WorkerIdInUseError(this.#worker.workerId, { cause: error });
    this.#worker.logger.error?.(this.#idInUse.message, { workerId: this.#worker.workerId, runningActivities: this.#parts.activityTasks.active });
    this.#parts.stop();
  }

  /** Registers again in place of the registration `stale`, unless that already happened. */
  async reregister(signal: AbortSignal, stale: string): Promise<void> {
    if (this.current?.registrationToken !== stale) {
      return;
    }
    this.reregistering ??= this.#recover(signal, stale).finally(() => {
      this.reregistering = null;
    });
    await this.reregistering;
  }

  /**
   * Replaces a lost registration. Registering puts every activity leased to
   * this worker back in the queue, so the running ones finish and report
   * first, and the poll loops take no new work meanwhile. The Server still
   * accepts those reports when it only superseded the registration, as it
   * does after an outage in which another worker recovered a workflow task
   * of this one. Recoveries in a row are spaced further apart each time. A
   * shutdown ends the wait and always wins.
   */
  async #recover(signal: AbortSignal, lost: string): Promise<void> {
    this.#lostToken = lost;
    const attempt = ++this.#recoveries;
    const delayMs = reregistrationDelay(attempt);
    this.#worker.logger.warn?.(
      attempt === 1
        ? 'worker registration was lost; taking no new work until running activities have finished and the worker has registered again'
        : 'worker registration was lost again; taking no new work until the worker has registered again',
      { workerId: this.#worker.workerId, attempt, delayMs, runningActivities: this.#parts.activityTasks.active },
    );
    await Promise.all([sleep(delayMs, signal), this.#parts.activityTasks.stopUnknown(signal).then(() => this.#parts.activityTasks.finished(signal))]);
    if (signal.aborted) {
      return;
    }
    this.#parts.warmRuns.clear();
    this.#parts.sessionLeases.held.clear();
    const { registrationToken } = await this.register(signal).catch((error: unknown) => {
      if (registrationRefused(error)) {
        this.refusal = error;
      }
      throw error;
    });
    this.#recoveredAt = performance.now();
    this.pollRefused = false;
    this.#worker.logger.warn?.('worker replaced its lost registration', {
      workerId: this.#worker.workerId,
      attempt,
      previousRegistration: await registrationLabel(lost),
      registration: await registrationLabel(registrationToken),
    });
  }

  async deregister(): Promise<void> {
    const registration = this.current;
    if (registration === null) {
      return;
    }
    this.current = null;
    const timeout = new AbortController();
    const timer = setTimeout(() => {
      timeout.abort();
    }, this.#parts.activityTasks.lost.length > 0 ? GOODBYE_AFTER_LOSS_MS : GOODBYE_TIMEOUT_MS);
    try {
      await this.#worker.transport.request('deregister worker', `/worker/registrations/${segment(this.#worker.workerId)}/deregister`, {
        plane: 'worker',
        body: { registration_token: registration.registrationToken },
        signal: timeout.signal,
      });
    } catch (error) {
      this.#worker.logger.warn?.('worker deregistration failed', { error: String(error) });
    } finally {
      clearTimeout(timer);
    }
  }

  async heartbeatLoop(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      await sleep((this.current?.heartbeatIntervalSeconds ?? 10) * 1000, signal);
      if (signal.aborted || this.current === null) {
        return;
      }
      const token = this.current.registrationToken;
      try {
        await this.#sendHeartbeat(signal, token);
      } catch (error) {
        if (signal.aborted) {
          return;
        }
        if (registrationLost(error)) {
          await this.reregister(signal, token).catch((cause: unknown) => {
            this.#worker.logger.error?.('worker registration failed', { error: String(cause) });
          });
        } else {
          this.#worker.logger.warn?.('worker heartbeat failed', { error: String(error) });
        }
      }
    }
  }

  async #sendHeartbeat(signal: AbortSignal, token: string): Promise<void> {
    const body: Record<string, unknown> = {
      worker_id: this.#worker.workerId,
      registration_token: token,
      process_metrics: PROCESS_METRICS,
      task_queues: [this.#worker.taskQueue],
      active_slots: this.#parts.workflowTasks.active + this.#parts.activityTasks.active,
    };
    body['available_worker_session_slots'] = this.#parts.sessionLeases.held.availableSlots();
    try {
      await this.#worker.transport.request('worker heartbeat', '/worker/heartbeat', { plane: 'worker', body, signal, timeoutMs: HEARTBEAT_TIMEOUT_MS });
    } catch (error) {
      this.#checkIdInUse(error, token);
      throw error;
    }
    const registration = this.current;
    if (!this.pollRefused && registration?.registrationToken === token && performance.now() - this.#recoveredAt >= registration.heartbeatIntervalSeconds * 1000) {
      this.#recoveries = 0;
    }
  }

  /** Forgets that another process has the worker's id: the worker runs anew. */
  start(): void {
    this.#idInUse = null;
  }

  /** Whether the current registration is known to be lost. */
  lost(): boolean {
    return this.current?.registrationToken === this.#lostToken;
  }
}
