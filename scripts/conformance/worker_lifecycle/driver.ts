// Runs one shared worker lifecycle cell against a disposable Native Server
// with the installed TypeScript SDK and prints its receipt case object:
//
//   node scripts/conformance/worker_lifecycle/driver.ts CASE
//
// CASE is negotiation, sigterm_drain, terminal_report,
// shutdown_deregistration, shutdown_expiry, shutdown_provisional_delivery,
// shutdown_provisional_expiry, fenced_worker_release, stale_report or
// cancellation_latency. DW_ENDPOINT names the Server and
// DW_AUTH_TOKEN (or DW_AUTH_TOKEN_FILE) its token; DW_LIFECYCLE_FIXTURE
// names the pinned worker-lifecycle-v1.json for the two SIGTERM cells.
//
// The original worker of each SIGTERM and recovery cell is a child process
// of this script (`child MODE QUEUE`). It reports what its worker does as
// JSON lines on stdout, observed in-process at the SDK's `fetch` boundary,
// and waits for a release byte on stdin where the cell holds a reply.

import { spawn, type ChildProcessByStdio } from 'node:child_process';
import type { Readable, Writable } from 'node:stream';
import { randomBytes } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

import {
  ActivityFailure,
  ApplicationFailure,
  Client,
  defineActivity,
  defineWorkflow,
  HttpTransport,
  implementActivity,
  segment,
  Worker,
  type ActivityImplementation,
  type FetchFunction,
  type WorkerOptions,
  type WorkflowDefinition,
} from '@durable-workflow/sdk';

import { readTokenFile, monotonicClock } from '../support.ts';
import {
  cancellationHistory,
  claimFromPoll,
  drainHistory,
  loadFixture,
  provisionalHistory,
  record,
  recoveryHistory,
  retryRecorded,
  type Claim,
  type LifecycleFixture,
  type RecoveryCell,
} from './receipt.ts';

const SCRIPT = fileURLToPath(import.meta.url);
const endpoint = process.env['DW_ENDPOINT'] ?? '';
const token = process.env['DW_AUTH_TOKEN_FILE'] !== undefined && process.env['DW_AUTH_TOKEN_FILE'] !== ''
  ? readTokenFile(process.env['DW_AUTH_TOKEN_FILE'])
  : (process.env['DW_AUTH_TOKEN'] ?? '');

const DRAINED_RESULT = 'drained activity';
const TERMINAL_RESULT = 'observed terminal activity failure';
const REPLACEMENT_RESULT = 'replacement completed';

/**
 * The cancellation budget this driver declares before the run:
 * - observation_interval_ms: the activity heartbeats every 250 ms, and a
 *   TypeScript activity sees a cancellation only in a heartbeat answer;
 * - observation_request_timeout_ms: the SDK sets no timeout on a heartbeat
 *   request, so the driver's `fetch` bounds each one at 1 s;
 * - callback_cleanup_timeout_ms: the callback returns on the abort event;
 *   500 ms is its allowance, as for the Go worker's stop grace.
 */
export const CANCELLATION_BUDGET = { observation_interval_ms: 250, observation_request_timeout_ms: 1000, callback_cleanup_timeout_ms: 500 } as const;

// ------------------------------------------------------------ definitions

const drainActivity = defineActivity<[], string>('lifecycle.sigterm.activity');
const drainWorkflow = defineWorkflow('lifecycle.sigterm', async (ctx) => ctx.activity(drainActivity));

function terminalDefinitions(fixture: LifecycleFixture) {
  const { retryPolicy, expected } = fixture.terminal;
  const activity = defineActivity<[], string>('lifecycle.terminal.activity', {
    retryPolicy: { maxAttempts: retryPolicy.max_attempts, nonRetryableErrorTypes: retryPolicy.non_retryable_error_types },
  });
  const workflow = defineWorkflow('lifecycle.terminal', async (ctx) => {
    try {
      await ctx.activity(activity);
    } catch (error) {
      if (error instanceof ActivityFailure && error.failureType === expected.exception_type && error.message === expected.message && error.nonRetryable === expected.non_retryable) {
        return TERMINAL_RESULT;
      }
      throw error;
    }
    throw new Error('the activity completed without its expected terminal failure');
  });
  return { activity, workflow };
}

const recoveryActivity = defineActivity<[], string>('lifecycle.shutdown-recovery.activity', { retryPolicy: { maxAttempts: 2 } });
const recoveryWorkflow = defineWorkflow('lifecycle.shutdown-recovery', async (ctx) => ctx.activity(recoveryActivity));

const reservedActivity = defineActivity<[], string>('lifecycle.shutdown-recovery.activity', { retryPolicy: { maxAttempts: 1 } });
const reservedWorkflow = defineWorkflow('lifecycle.shutdown-provisional', async (ctx) => ctx.activity(reservedActivity));

const cancelActivity = defineActivity<[], string>('lifecycle.cancellation-latency.activity', {
  startToCloseTimeout: 60,
  retryPolicy: { maxAttempts: 1 },
  cancellationPolicy: 'wait_cancellation_completed',
});
const cancelWorkflow = defineWorkflow('lifecycle.cancellation-latency', async (ctx) => ctx.activity(cancelActivity));

// -------------------------------------------------------------- utilities

function apiPath(url: string): string {
  return new URL(url).pathname;
}

function requestBody(init: RequestInit): Record<string, unknown> {
  try {
    return record(JSON.parse(typeof init.body === 'string' ? init.body : '{}')) ?? {};
  } catch {
    return {};
  }
}

function parseJson(bytes: Uint8Array): Record<string, unknown> {
  try {
    return record(JSON.parse(new TextDecoder().decode(bytes))) ?? {};
  } catch {
    return {};
  }
}

/** Sends a request with the global fetch and reads the whole answer. */
async function exchange(url: string, init: RequestInit): Promise<{ response: Response; bytes: Uint8Array }> {
  const response = await fetch(url, init);
  const bytes = new Uint8Array(await response.arrayBuffer());
  return { response, bytes };
}

/** The answer again, from the bytes already read (decoded, so without its transfer headers). */
function rebuild(response: Response, bytes: Uint8Array): Response {
  const headers = new Headers(response.headers);
  headers.delete('content-encoding');
  headers.delete('content-length');
  return new Response(bytes.byteLength === 0 || response.status === 204 ? null : bytes, { status: response.status, statusText: response.statusText, headers });
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function queueName(kind: string): string {
  return `ts-lifecycle-${kind}-${randomBytes(6).toString('hex')}`;
}

function control(): HttpTransport {
  return new HttpTransport({ endpoint, token });
}

function client(): Client {
  return new Client({ endpoint, token });
}

async function exportHistory(workflowId: string, runId: string): Promise<unknown> {
  return control().request('export history', `/workflows/${segment(workflowId)}/runs/${segment(runId)}/history/export`, { plane: 'control' });
}

async function historyPage(workflowId: string, runId: string): Promise<Record<string, unknown>> {
  return control().request<Record<string, unknown>>('read history', `/workflows/${segment(workflowId)}/runs/${segment(runId)}/history`, {
    plane: 'control',
    query: { page_size: 100 },
  });
}

/** Why a worker of this process ended by itself. What waits for that worker ends with it. */
let workerError: { readonly error: unknown } | undefined;

async function until<T>(what: string, deadline: number, check: () => Promise<T | undefined>, intervalMs = 80): Promise<T> {
  for (;;) {
    const value = await check();
    if (value !== undefined) {
      return value;
    }
    if (workerError !== undefined) {
      throw workerError.error;
    }
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`);
    }
    await sleep(intervalMs);
  }
}

async function scheduled(workflowId: string, runId: string, deadline: number): Promise<void> {
  await until('the activity to be scheduled', deadline, async () => {
    const page = await historyPage(workflowId, runId);
    const events = Array.isArray(page['events']) ? page['events'] : [];
    return events.some((event) => record(event)?.['event_type'] === 'ActivityScheduled') ? true : undefined;
  });
}

/** Runs a worker until `stop()`; `stop()` resolves once it has deregistered. */
function background(options: WorkerOptions): { worker: Worker; stop: () => Promise<void> } {
  const worker = new Worker(options);
  const controller = new AbortController();
  const running = worker.run({ signal: controller.signal }).catch((error: unknown) => {
    workerError ??= { error };
  });
  return {
    worker,
    stop: async () => {
      controller.abort();
      await running;
    },
  };
}

function workflowWorker(queue: string, workflow: WorkflowDefinition<readonly never[], unknown>, fetchFunction?: FetchFunction) {
  const options: WorkerOptions = { endpoint, token, taskQueue: queue, workerId: `${queue}-workflow`, workflows: [workflow], pollTimeoutSeconds: 5 };
  if (fetchFunction !== undefined) {
    options.fetch = fetchFunction;
  }
  return background(options);
}

// ---------------------------------------------------------- child workers

interface WorkerEvent {
  kind: string;
  claim?: Claim;
  polls?: number;
  callbacks?: number;
  recorded?: boolean;
  attempt_id?: string;
  release?: { attempt_id: string; owner: string; outcome: string };
}

function emit(event: WorkerEvent): void {
  process.stdout.write(`${JSON.stringify(event)}\n`);
}

/** Resolves with the first byte the parent writes to stdin. */
function releaseByte(): Promise<void> {
  return new Promise((resolve, reject) => {
    process.stdin.once('data', () => {
      process.stdin.pause();
      process.stdin.destroy();
      resolve();
    });
    process.stdin.once('end', () => reject(new Error('the driver closed stdin before releasing the worker')));
  });
}

type ChildMode = 'worker' | 'terminal-worker' | 'hold-worker' | 'release-worker' | 'stale-worker';

async function runChild(mode: ChildMode, queue: string): Promise<void> {
  const stop = new AbortController();
  let draining = false;
  let polls = 0;
  let callbacks = 0;
  let heldPoll = false;
  let heldReport = false;
  process.once('SIGTERM', () => {
    draining = true;
    emit({ kind: 'drain_started' });
    stop.abort();
  });
  // The drain and terminal cells and the held poll wait for the driver.
  const release = mode === 'worker' || mode === 'terminal-worker' || mode === 'hold-worker' ? releaseByte() : null;
  release?.catch(() => undefined);

  const observing: FetchFunction = async (url, init) => {
    const path = apiPath(url);
    const method = init.method ?? 'GET';
    const activityRoute = path.startsWith('/api/worker/activity-tasks/');
    if (path === '/api/worker/activity-tasks/poll' && draining) {
      polls++;
    }
    const failure = method === 'POST' && activityRoute && path.endsWith('/fail');
    const completion = method === 'POST' && activityRoute && path.endsWith('/complete');
    if (mode === 'terminal-worker' && failure && !heldReport) {
      // Hold the selected report until the driver has seen the drain start.
      heldReport = true;
      emit({ kind: 'outcome_selected' });
      await release;
      emit({ kind: 'report_released' });
    }
    if (path === '/api/worker/activity-tasks/poll') {
      // The whole answer is read before it is held, as a reply that has
      // reached the worker's network stack.
      const { response, bytes } = await exchange(url, init);
      const claim = response.ok ? claimFromPoll(parseJson(bytes)) : null;
      if (claim !== null) {
        if (heldPoll) {
          throw new Error('the original worker received more than one activity');
        }
        heldPoll = true;
        emit({ kind: 'claim', claim });
        if (mode === 'hold-worker') {
          await release;
          emit({ kind: 'reply_released' });
          // An aborted fetch discards a reply that arrives after the abort.
          // A reservation stands for the reply that had just been read.
          if (init.signal?.aborted === true && !claim.admission_required) {
            throw init.signal.reason;
          }
        }
      }
      return rebuild(response, bytes);
    }
    const { response, bytes } = await exchange(url, init);
    if (response.ok && method === 'POST' && path.startsWith('/api/worker/registrations/') && path.endsWith('/deregister')) {
      emit({ kind: 'deregistered' });
    }
    if (response.ok && (failure || completion) && (mode === 'worker' || mode === 'terminal-worker')) {
      emit({ kind: 'outcome_recorded' });
    }
    if (response.ok && activityRoute && path.endsWith('/release')) {
      const answer = parseJson(bytes);
      emit({
        kind: 'release_acknowledged',
        release: { attempt_id: String(answer['activity_attempt_id'] ?? ''), owner: String(answer['lease_owner'] ?? ''), outcome: String(answer['outcome'] ?? '') },
      });
    }
    if (failure && mode === 'release-worker') {
      const answer = parseJson(bytes);
      const sent = requestBody(init);
      emit({
        kind: 'retry_reported',
        recorded: answer['recorded'] === true && response.ok,
        attempt_id: String(answer['activity_attempt_id'] ?? sent['activity_attempt_id'] ?? ''),
      });
    }
    return rebuild(response, bytes);
  };

  let implementation: ActivityImplementation<readonly never[], unknown>;
  if (mode === 'worker') {
    implementation = implementActivity(drainActivity, async (context) => {
      callbacks++;
      emit({ kind: 'callback_started' });
      await Promise.race([
        release,
        new Promise((_, reject) => context.signal.addEventListener('abort', () => reject(context.signal.reason as Error), { once: true })),
      ]);
      return DRAINED_RESULT;
    }) as ActivityImplementation<readonly never[], unknown>;
  } else if (mode === 'terminal-worker') {
    const { input } = loadFixture(process.env['DW_LIFECYCLE_FIXTURE']).terminal;
    implementation = implementActivity('lifecycle.terminal.activity', async () => {
      callbacks++;
      let error: Error = new ApplicationFailure(input.message, { type: input.exception_type, nonRetryable: input.non_retryable });
      for (const message of input.wrappers) {
        error = new Error(message, { cause: error });
      }
      throw error;
    }) as ActivityImplementation<readonly never[], unknown>;
  } else {
    implementation = implementActivity(recoveryActivity, async (context) => {
      callbacks++;
      emit({ kind: 'callback_started' });
      if (mode === 'release-worker') {
        await new Promise((_, reject) => context.signal.addEventListener('abort', () => reject(context.signal.reason as Error), { once: true }));
      }
      return mode === 'stale-worker' ? 'original stale result' : 'original callback should not run';
    }) as ActivityImplementation<readonly never[], unknown>;
  }

  const options: WorkerOptions = {
    endpoint,
    token,
    taskQueue: queue,
    workerId: mode === 'worker' || mode === 'terminal-worker' ? `${queue}-activity` : `${queue}-original`,
    activities: [implementation],
    pollTimeoutSeconds: 5,
    fetch: observing,
  };
  if (mode === 'release-worker') {
    // A bounded drain: the running callback is stopped with worker_shutdown.
    options.activityShutdownGraceMs = 100;
  }
  await new Worker(options).run({ signal: stop.signal });
  emit({ kind: 'worker_stopped', polls, callbacks });
  process.exit(0);
}

// ---------------------------------------------------------- child handles

class ChildWorker {
  readonly process: ChildProcessByStdio<Writable, Readable, null>;
  readonly seen: WorkerEvent[] = [];
  readonly #lines: string[] = [];
  #waiting: (() => void) | null = null;
  #ended = false;
  readonly exited: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;

  constructor(mode: ChildMode, queue: string, environment: NodeJS.ProcessEnv = process.env) {
    this.process = spawn(process.execPath, [SCRIPT, 'child', mode, queue], { env: environment, stdio: ['pipe', 'pipe', 'inherit'] });
    this.exited = new Promise((resolve) => this.process.once('exit', (code, signal) => resolve({ code, signal })));
    const lines = createInterface({ input: this.process.stdout });
    lines.on('line', (line) => {
      this.#lines.push(line);
      this.#waiting?.();
    });
    lines.on('close', () => {
      this.#ended = true;
      this.#waiting?.();
    });
  }

  /** The next event, which must be `expected`. */
  async next(expected: string, timeoutMs = 30_000): Promise<WorkerEvent> {
    const deadline = Date.now() + timeoutMs;
    while (this.#lines.length === 0) {
      if (this.#ended) {
        throw new Error(`the worker exited before reporting ${expected}`);
      }
      const left = deadline - Date.now();
      if (left <= 0) {
        throw new Error(`timed out waiting for ${expected}`);
      }
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, left);
        this.#waiting = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.#waiting = null;
    }
    const event = JSON.parse(this.#lines.shift() as string) as WorkerEvent;
    this.seen.push(event);
    if (event.kind !== expected) {
      throw new Error(`expected ${expected}, observed ${event.kind}`);
    }
    return event;
  }

  /** Reads until stdout closes; fails on any further event. */
  async ended(): Promise<void> {
    while (!this.#ended || this.#lines.length > 0) {
      if (this.#lines.length > 0) {
        throw new Error(`unexpected worker observation ${this.#lines[0]}`);
      }
      await new Promise<void>((resolve) => {
        this.#waiting = resolve;
      });
      this.#waiting = null;
    }
  }

  releaseOne(): void {
    this.process.stdin.write(Buffer.from([1]));
  }

  kill(): void {
    if (this.process.exitCode === null && this.process.signalCode === null) {
      this.process.kill('SIGKILL');
    }
  }
}

// -------------------------------------------------------- SIGTERM cells

async function sigtermCell(terminal: boolean): Promise<Record<string, unknown>> {
  const fixture = loadFixture(process.env['DW_LIFECYCLE_FIXTURE']);
  const deadline = Date.now() + fixture.exitLimitMs + 30_000;
  const queue = queueName(terminal ? 'terminal' : 'drain');
  const definitions = terminal ? terminalDefinitions(fixture) : { workflow: drainWorkflow };
  const workflows = workflowWorker(queue, definitions.workflow as WorkflowDefinition<readonly never[], unknown>);
  let child: ChildWorker | null = null;
  try {
    const handle = await client().start(definitions.workflow, { workflowId: queue, taskQueue: queue });
    const runId = handle.runId as string;
    await scheduled(queue, runId, deadline);
    const elapsed = monotonicClock();
    const timeline: Record<string, number> = {};
    child = new ChildWorker(terminal ? 'terminal-worker' : 'worker', queue);
    const read = async (kind: string): Promise<WorkerEvent> => {
      const event = await child!.next(kind);
      timeline[kind] = elapsed();
      return event;
    };
    await read('claim');
    await read(terminal ? 'outcome_selected' : 'callback_started');
    timeline['sigterm'] = elapsed();
    child.process.kill('SIGTERM');
    await read('drain_started');
    child.releaseOne();
    if (terminal) {
      await read('report_released');
    }
    await read('outcome_recorded');
    await read('deregistered');
    const stopped = await child.next('worker_stopped');
    const exit = await child.exited;
    timeline['exit'] = elapsed();
    if (exit.code === null) {
      throw new Error(`the worker stopped on ${String(exit.signal)}`);
    }
    const polls = stopped.polls ?? -1;
    const callbacks = stopped.callbacks ?? -1;
    if (polls !== 0 || callbacks !== 1 || timeline['exit']! - timeline['sigterm']! > fixture.exitLimitMs) {
      throw new Error(`the worker did not drain within the shared limits (polls ${polls}, callbacks ${callbacks})`);
    }
    const result = await handle.result({ signal: AbortSignal.timeout(Math.max(1, deadline - Date.now())) });
    if (result !== (terminal ? TERMINAL_RESULT : DRAINED_RESULT)) {
      throw new Error('the workflow returned an unexpected activity result');
    }
    const history = drainHistory(await exportHistory(queue, runId), runId, `${queue}-activity`, terminal ? 'ActivityFailed' : 'ActivityCompleted');
    const original = { ...history.original_attempt, callbacks };
    if (!terminal) {
      return {
        run_id: runId,
        activity_id: history.activity_id,
        original_attempt: original,
        terminal_outcomes: history.terminal_outcomes,
        exit_status: exit.code,
        new_polls_after_drain_starts: polls,
        timeline_ms: pick(timeline, ['callback_started', 'sigterm', 'drain_started', 'outcome_recorded', 'exit']),
      };
    }
    const { expected, retryPolicy } = fixture.terminal;
    const [outcome] = history.terminal_outcomes;
    if (outcome?.exception_type !== expected.exception_type || outcome.non_retryable !== expected.non_retryable) {
      throw new Error('the recorded terminal failure changed its type or retry decision');
    }
    if (JSON.stringify(history.retry_policy) !== JSON.stringify(retryPolicy)) {
      throw new Error(`the recorded failure has an unexpected retry policy ${JSON.stringify(history.retry_policy)}`);
    }
    return {
      run_id: runId,
      activity_id: history.activity_id,
      original_attempt: original,
      terminal_outcomes: history.terminal_outcomes,
      retry_policy: retryPolicy,
      scheduled_retries: 0,
      timeline_ms: pick(timeline, ['outcome_selected', 'sigterm', 'report_released', 'outcome_recorded']),
    };
  } finally {
    child?.kill();
    await workflows.stop();
  }
}

function pick(timeline: Record<string, number>, keys: readonly string[]): Record<string, number> {
  const picked: Record<string, number> = {};
  for (const key of keys) {
    if (timeline[key] === undefined) {
      throw new Error(`the timeline is missing ${key}`);
    }
    picked[key] = timeline[key];
  }
  return picked;
}

// ------------------------------------------------------- recovery cells

type RecoveryMode = 'shutdown_deregistration' | 'shutdown_expiry' | 'fenced_worker_release' | 'stale_report';

const EXPECTED_REASON: Record<RecoveryMode, string> = {
  shutdown_deregistration: 'worker_deregistered',
  shutdown_expiry: 'lease_expired',
  fenced_worker_release: 'worker_lost',
  stale_report: 'lease_expired',
};

interface StaleResult {
  attemptId: string;
  status: number;
  recorded: boolean | null;
  reason: string;
}

/**
 * A loopback relay for the original worker. It holds the first activity
 * report; once the worker is gone and the attempt retried, the driver
 * releases it as the late report a delayed network path would deliver.
 */
class StaleProxy {
  readonly #server = createServer((request, response) => {
    void this.#serve(request, response);
  });
  readonly selected: Promise<string>;
  #select!: (attemptId: string) => void;
  #release!: () => void;
  readonly #released = new Promise<void>((resolve) => {
    this.#release = resolve;
  });
  readonly result: Promise<StaleResult>;
  #settle!: (result: StaleResult) => void;
  #fail!: (error: unknown) => void;
  #held = false;

  constructor() {
    this.selected = new Promise((resolve) => {
      this.#select = resolve;
    });
    this.result = new Promise((resolve, reject) => {
      this.#settle = resolve;
      this.#fail = reject;
    });
    this.result.catch(() => undefined);
  }

  async listen(): Promise<string> {
    await new Promise<void>((resolve) => this.#server.listen(0, '127.0.0.1', resolve));
    return `http://127.0.0.1:${(this.#server.address() as AddressInfo).port}`;
  }

  deliver(): Promise<StaleResult> {
    this.#release();
    return this.result;
  }

  close(): void {
    this.#server.closeAllConnections();
    this.#server.close();
  }

  async #serve(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const chunks: Buffer[] = [];
    for await (const chunk of request) {
      chunks.push(chunk as Buffer);
    }
    const body = Buffer.concat(chunks);
    const path = (request.url ?? '/').split('?')[0] as string;
    const report = request.method === 'POST' && path.startsWith('/api/worker/activity-tasks/') && (path.endsWith('/complete') || path.endsWith('/fail'));
    if (report && !this.#held) {
      this.#held = true;
      const attemptId = String(record(JSON.parse(body.toString('utf8') || '{}'))?.['activity_attempt_id'] ?? '');
      this.#select(attemptId);
      await this.#released;
      try {
        const { status, bytes } = await this.#forward(request, body, AbortSignal.timeout(8000));
        const answer = parseJson(bytes);
        this.#settle({
          attemptId,
          status,
          recorded: typeof answer['recorded'] === 'boolean' ? answer['recorded'] : null,
          reason: String(answer['reason'] ?? ''),
        });
      } catch (error) {
        this.#fail(error);
      }
      response.destroy();
      return;
    }
    const controller = new AbortController();
    response.once('close', () => {
      if (!response.writableEnded) {
        controller.abort();
      }
    });
    try {
      const { status, bytes, type } = await this.#forward(request, body, controller.signal);
      response.writeHead(status, { 'content-type': type });
      response.end(bytes);
    } catch {
      if (!response.headersSent && !response.destroyed) {
        response.writeHead(502);
        response.end();
      }
    }
  }

  async #forward(request: IncomingMessage, body: Buffer, signal: AbortSignal): Promise<{ status: number; bytes: Uint8Array; type: string }> {
    const headers = new Headers();
    for (const [name, value] of Object.entries(request.headers)) {
      if (value === undefined || ['host', 'connection', 'content-length', 'accept-encoding', 'transfer-encoding'].includes(name)) {
        continue;
      }
      headers.set(name, Array.isArray(value) ? value.join(', ') : value);
    }
    const init: RequestInit = { method: request.method ?? 'GET', headers, signal, redirect: 'manual' };
    if (body.byteLength > 0) {
      init.body = body;
    }
    const { response, bytes } = await exchange(`${endpoint}${request.url ?? '/'}`, init);
    return { status: response.status, bytes, type: response.headers.get('content-type') ?? 'application/json' };
  }
}

async function recoveryCell(mode: RecoveryMode): Promise<Record<string, unknown>> {
  const deadline = Date.now() + 60_000;
  const elapsed = monotonicClock();
  const timeline: Record<string, number> = {};
  const queue = queueName('recovery');
  const workflows = workflowWorker(queue, recoveryWorkflow as WorkflowDefinition<readonly never[], unknown>);
  let child: ChildWorker | null = null;
  let proxy: StaleProxy | null = null;
  let replacement: ReturnType<typeof background> | null = null;
  try {
    const handle = await client().start(recoveryWorkflow, { workflowId: queue, taskQueue: queue });
    const runId = handle.runId as string;
    await scheduled(queue, runId, deadline);
    const read = async (kind: string): Promise<WorkerEvent> => {
      const event = await child!.next(kind);
      timeline[kind] = elapsed();
      return event;
    };
    let claim: Claim;
    let originalCallbacks = 0;
    if (mode === 'stale_report') {
      proxy = new StaleProxy();
      const relay = await proxy.listen();
      child = new ChildWorker('stale-worker', queue, { ...process.env, DW_ENDPOINT: relay });
      claim = (await read('claim')).claim as Claim;
      await read('callback_started');
      if ((await proxy.selected) !== claim.activity_attempt_id) {
        throw new Error('the held report names another attempt');
      }
      // The worker selected its outcome; stop it before the report reaches
      // the Server, so it can neither renew nor deregister.
      child.kill();
      await child.exited;
      originalCallbacks = 1;
    } else if (mode === 'shutdown_expiry') {
      child = new ChildWorker('hold-worker', queue);
      claim = (await read('claim')).claim as Claim;
      child.kill();
      const exit = await child.exited;
      await child.ended();
      if (exit.signal !== 'SIGKILL') {
        throw new Error('the original worker stopped without the fixture signal');
      }
      timeline['process_stopped'] = elapsed();
      if (claim.lease_expires_at === null) {
        throw new Error('the activity claim names no lease_expires_at');
      }
      const remaining = Date.parse(claim.lease_expires_at) - Date.now();
      if (!(remaining > 0 && remaining <= 10_000)) {
        throw new Error(`unexpected fixture lease remaining ${remaining} ms`);
      }
      await sleep(remaining);
      timeline['lease_expired'] = elapsed();
    } else {
      const release = mode === 'fenced_worker_release';
      child = new ChildWorker(release ? 'release-worker' : 'hold-worker', queue);
      claim = (await read('claim')).claim as Claim;
      if (release) {
        await read('callback_started');
      }
      timeline['sigterm'] = elapsed();
      child.process.kill('SIGTERM');
      await read('drain_started');
      if (release) {
        const reported = await read('retry_reported');
        if (reported.recorded !== true || reported.attempt_id !== claim.activity_attempt_id) {
          throw new Error("the Server did not record the original worker's release");
        }
      } else {
        child.releaseOne();
        await read('reply_released');
      }
      await read('deregistered');
      const stopped = await child.next('worker_stopped');
      originalCallbacks = stopped.callbacks ?? -1;
      if (originalCallbacks !== (release ? 1 : 0)) {
        throw new Error('the original worker ran an unexpected number of callbacks');
      }
      const exit = await child.exited;
      if (exit.code !== 0) {
        throw new Error(`the original worker exited with ${String(exit.code ?? exit.signal)}`);
      }
      delete timeline['drain_started'];
    }
    if (claim.lease_owner !== `${queue}-original` || claim.run_id !== runId || claim.activity_attempt_id === '' || claim.activity_execution_id === '') {
      throw new Error('the original poll did not identify the workflow and attempt');
    }
    const reason = EXPECTED_REASON[mode];
    await until(`the ${reason} retry`, deadline, async () => (retryRecorded(await historyPage(queue, runId), claim, reason) ? true : undefined));
    let stale: StaleResult | null = null;
    if (mode === 'stale_report') {
      stale = await (proxy as StaleProxy).deliver();
      if (stale.attemptId !== claim.activity_attempt_id || stale.status !== 409) {
        throw new Error(`the stale report was not refused (HTTP ${stale.status})`);
      }
      if (stale.recorded === true) {
        throw new Error('the Server recorded the stale report');
      }
      process.stderr.write(`stale report refused: HTTP ${stale.status} reason=${JSON.stringify(stale.reason)} recorded_field_present=${stale.recorded !== null}\n`);
    } else {
      timeline['retry'] = elapsed();
    }

    let replacementCalls = 0;
    const replacementOwner = `${queue}-replacement`;
    replacement = background({
      endpoint,
      token,
      taskQueue: queue,
      workerId: replacementOwner,
      pollTimeoutSeconds: 5,
      activities: [
        implementActivity(recoveryActivity, async () => {
          replacementCalls++;
          return REPLACEMENT_RESULT;
        }) as ActivityImplementation<readonly never[], unknown>,
      ],
    });
    const output = await handle.result({ signal: AbortSignal.timeout(Math.max(1, deadline - Date.now())) });
    if (output !== REPLACEMENT_RESULT || replacementCalls !== 1) {
      throw new Error('the replacement did not produce the one expected result');
    }
    const cell: RecoveryCell & Record<string, unknown> = { ...recoveryHistory(await exportHistory(queue, runId), runId, claim, replacementOwner, reason) };
    cell.original_attempt.callbacks = originalCallbacks;
    if (mode === 'fenced_worker_release') {
      cell.retry['recorded'] = true;
    }
    if (stale !== null) {
      cell['stale_report'] = { attempt_id: stale.attemptId, recorded: false };
    } else {
      cell['timeline_ms'] = timeline;
    }
    return cell;
  } finally {
    child?.kill();
    proxy?.close();
    await replacement?.stop();
    await workflows.stop();
  }
}

// ------------------------------------------------- reserved activity cells

/**
 * The worker is stopped (or killed, with `expiry`) while it holds the reply
 * that reserves an activity with a single attempt. The activity must run
 * elsewhere at attempt one.
 */
async function provisionalCell(expiry: boolean): Promise<Record<string, unknown>> {
  const deadline = Date.now() + 60_000;
  const elapsed = monotonicClock();
  const timeline: Record<string, number> = {};
  const queue = queueName('provisional');
  const workflows = workflowWorker(queue, reservedWorkflow as WorkflowDefinition<readonly never[], unknown>);
  let child: ChildWorker | null = null;
  let replacement: ReturnType<typeof background> | null = null;
  try {
    const handle = await client().start(reservedWorkflow, { workflowId: queue, taskQueue: queue });
    const runId = handle.runId as string;
    await scheduled(queue, runId, deadline);
    child = new ChildWorker('hold-worker', queue);
    const read = async (kind: string): Promise<WorkerEvent> => {
      const event = await child!.next(kind);
      timeline[kind] = elapsed();
      return event;
    };
    const claim = (await read('claim')).claim as Claim;
    let release: WorkerEvent['release'];
    if (expiry) {
      child.kill();
      await child.exited;
      await child.ended();
      timeline['process_stopped'] = elapsed();
    } else {
      timeline['sigterm'] = elapsed();
      child.process.kill('SIGTERM');
      await read('drain_started');
      child.releaseOne();
      await read('reply_released');
      release = (await read('release_acknowledged')).release;
      await child.next('deregistered');
      const stopped = await child.next('worker_stopped');
      const exit = await child.exited;
      timeline['exit'] = elapsed();
      if (stopped.callbacks !== 0 || exit.code !== 0) {
        throw new Error(`the original worker ran ${String(stopped.callbacks)} callbacks and exited with ${String(exit.code ?? exit.signal)}`);
      }
    }
    let calls = 0;
    const owner = `${queue}-replacement`;
    timeline['replacement_started'] = elapsed();
    replacement = background({
      endpoint,
      token,
      taskQueue: queue,
      workerId: owner,
      pollTimeoutSeconds: 5,
      activities: [
        implementActivity(reservedActivity, async () => {
          calls++;
          return REPLACEMENT_RESULT;
        }) as ActivityImplementation<readonly never[], unknown>,
      ],
    });
    const output = await handle.result({ signal: AbortSignal.timeout(Math.max(1, deadline - Date.now())) });
    timeline['outcome_recorded'] = elapsed();
    if (output !== REPLACEMENT_RESULT || calls !== 1) {
      throw new Error('the replacement did not produce the one expected result');
    }
    const cell: Record<string, unknown> = { ...provisionalHistory(await exportHistory(queue, runId), runId, claim, owner) };
    if (!expiry) {
      cell['release'] = release;
      cell['exit_status'] = 0;
    }
    cell['timeline_ms'] = timeline;
    return cell;
  } finally {
    child?.kill();
    await replacement?.stop();
    await workflows.stop();
  }
}

// ---------------------------------------------- cancellation latency cell

async function cancellationCell(): Promise<Record<string, unknown>> {
  const deadline = Date.now() + 60_000;
  const elapsed = monotonicClock();
  const timeline: Record<string, number> = {};
  const mark = (point: string): void => {
    timeline[point] ??= elapsed();
  };
  const queue = queueName('cancellation');
  let observation: 'heartbeat' | 'status' | null = null;

  const observe = (role: 'workflow' | 'activity'): FetchFunction => async (url, init) => {
    const path = apiPath(url);
    const heartbeat = role === 'activity' && path.startsWith('/api/worker/activity-tasks/') && path.endsWith('/heartbeat');
    const status = role === 'activity' && path.startsWith('/api/worker/activity-tasks/') && path.endsWith('/status');
    const delivery = role === 'workflow' && path.endsWith('/deliver-cancellation');
    let sent = init;
    if (heartbeat) {
      // The SDK sets no heartbeat request timeout; the driver bounds each one.
      const bound = AbortSignal.timeout(CANCELLATION_BUDGET.observation_request_timeout_ms);
      sent = { ...init, signal: init.signal === undefined || init.signal === null ? bound : AbortSignal.any([init.signal, bound]) };
    }
    const { response, bytes } = await exchange(url, sent);
    if (response.ok && (heartbeat || status || delivery)) {
      const answer = parseJson(bytes);
      if (delivery && (answer['delivered'] === true || answer['reason'] === 'cancellation_waiting_for_activity')) {
        mark('canonical_delivery');
      }
      if ((heartbeat || status) && answer['cancel_requested'] === true && answer['can_continue'] === false) {
        observation ??= heartbeat ? 'heartbeat' : 'status';
      }
    }
    return rebuild(response, bytes);
  };

  let callbacks = 0;
  let started!: () => void;
  const callbackStarted = new Promise<void>((resolve) => {
    started = resolve;
  });
  const owner = `${queue}-activity`;
  const workflows = workflowWorker(queue, cancelWorkflow as WorkflowDefinition<readonly never[], unknown>, observe('workflow'));
  const activities = background({
    endpoint,
    token,
    taskQueue: queue,
    workerId: owner,
    pollTimeoutSeconds: 5,
    fetch: observe('activity'),
    activities: [
      implementActivity(cancelActivity, async (context) => {
        callbacks++;
        if (callbacks === 1) {
          mark('callback_started');
          started();
        }
        const stopped = new Promise<void>((resolve) => {
          if (context.signal.aborted) {
            resolve();
          }
          context.signal.addEventListener('abort', () => resolve(), { once: true });
        });
        while (!context.signal.aborted) {
          try {
            await context.heartbeat({ message: 'waiting for cancellation' });
          } catch {
            // A heartbeat past its bound is retried on the next interval.
          }
          await Promise.race([stopped, sleep(CANCELLATION_BUDGET.observation_interval_ms)]);
        }
        mark('callback_stopped');
        throw context.signal.reason;
      }) as ActivityImplementation<readonly never[], unknown>,
    ],
  });
  try {
    const handle = await client().start(cancelWorkflow, { workflowId: queue, taskQueue: queue });
    const runId = handle.runId as string;
    await Promise.race([
      callbackStarted,
      sleep(Math.max(1, deadline - Date.now())).then(() => {
        throw new Error('timed out waiting for the activity callback');
      }),
    ]);
    await handle.cancel('worker lifecycle cancellation latency', { cleanupTimeoutSeconds: 30 });
    mark('request_accepted');
    let returned = false;
    try {
      await handle.result({ signal: AbortSignal.timeout(Math.max(1, deadline - Date.now())) });
      returned = true;
    } catch {
      // A cancelled run has no result; the describe below tells it from a timeout.
    }
    if (returned || !(await handle.describe()).isTerminal) {
      throw new Error('the cancelled workflow returned a result or did not close');
    }
    const history = cancellationHistory(await exportHistory(queue, runId), runId, owner);
    for (const point of ['callback_started', 'request_accepted', 'canonical_delivery', 'callback_stopped']) {
      if (timeline[point] === undefined) {
        throw new Error(`the cancellation timeline is missing ${point}`);
      }
    }
    if (observation === null) {
      throw new Error('the activity worker never observed a stopping cancellation answer');
    }
    process.stderr.write(`cancellation observed in a ${observation} answer\n`);
    return {
      run_id: runId,
      activity_id: history.activity_id,
      original_attempt: { ...history.original_attempt, callbacks },
      terminal_outcomes: history.terminal_outcomes,
      timeline_ms: pick(timeline, ['callback_started', 'request_accepted', 'canonical_delivery', 'callback_stopped']),
      observation: { cancel_requested: true, can_continue: false },
      budget_ms: { ...CANCELLATION_BUDGET },
    };
  } finally {
    await activities.stop();
    await workflows.stop();
  }
}

// ----------------------------------------------------------- negotiation

/**
 * Whether a registration offered provisional activity delivery
 * (`activity_delivery_release_v1`) and the Server confirmed it. This worker
 * offers it to Server 3.79.0 and later. The answer selects the matrix.
 */
async function negotiation(): Promise<Record<string, boolean>> {
  const queue = queueName('negotiation');
  let offered = false;
  let confirmed = false;
  let registered = false;
  const observing: FetchFunction = async (url, init) => {
    const { response, bytes } = await exchange(url, init);
    if (apiPath(url) === '/api/worker/register' && response.ok) {
      const capabilities = requestBody(init)['capabilities'];
      offered = Array.isArray(capabilities) && capabilities.includes('activity_delivery_release_v1');
      const answer = parseJson(bytes);
      const delivery = record(record(answer['server_capabilities'])?.['activity_delivery_release_v1']);
      confirmed = delivery?.['supported'] === true && delivery['version'] === 1;
      registered = true;
    }
    return rebuild(response, bytes);
  };
  const worker = background({
    endpoint,
    token,
    taskQueue: queue,
    workerId: `${queue}-activity`,
    pollTimeoutSeconds: 1,
    fetch: observing,
    activities: [implementActivity(recoveryActivity, async () => REPLACEMENT_RESULT) as ActivityImplementation<readonly never[], unknown>],
  });
  try {
    await until('the worker to register', Date.now() + 15_000, async () => registered || undefined);
  } finally {
    await worker.stop();
  }
  return { activity_delivery_release_v1: offered && confirmed };
}

// ------------------------------------------------------------------- main

async function main(argv: readonly string[]): Promise<void> {
  if (endpoint === '') {
    throw new Error('DW_ENDPOINT must name a disposable Native Server');
  }
  const [command, ...rest] = argv;
  if (command === 'child' && rest.length === 2) {
    const [mode, queue] = rest as [ChildMode, string];
    if (!['worker', 'terminal-worker', 'hold-worker', 'release-worker', 'stale-worker'].includes(mode)) {
      throw new Error(`unknown child mode ${mode}`);
    }
    await runChild(mode, queue);
    return;
  }
  let cell: unknown;
  switch (rest.length === 0 ? command : undefined) {
    case 'negotiation':
      cell = await negotiation();
      break;
    case 'sigterm_drain':
      cell = await sigtermCell(false);
      break;
    case 'terminal_report':
      cell = await sigtermCell(true);
      break;
    case 'shutdown_deregistration':
    case 'shutdown_expiry':
    case 'fenced_worker_release':
    case 'stale_report':
      cell = await recoveryCell(command as RecoveryMode);
      break;
    case 'shutdown_provisional_delivery':
    case 'shutdown_provisional_expiry':
      cell = await provisionalCell(command === 'shutdown_provisional_expiry');
      break;
    case 'cancellation_latency':
      cell = await cancellationCell();
      break;
    default:
      throw new Error(
        'usage: driver.ts negotiation | sigterm_drain | terminal_report | shutdown_deregistration | shutdown_expiry | shutdown_provisional_delivery | shutdown_provisional_expiry | fenced_worker_release | stale_report | cancellation_latency',
      );
  }
  process.stdout.write(`${JSON.stringify(cell)}\n`);
  process.exit(0);
}

main(process.argv.slice(2)).catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`);
  process.exit(1);
});
