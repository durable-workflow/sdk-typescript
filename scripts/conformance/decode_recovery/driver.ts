// Runs one case of the shared payload decode-recovery fixture
// (https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json)
// against a running Native with the SDK that scripts/conformance/install.sh
// installed, and prints one JSON report:
//
//   node driver.ts CASE
//
// It reads DW_ENDPOINT and DW_AUTH_TOKEN, a DR_PREFIX for workflow ids and
// queues, DR_EXTERNAL_ROOT (the host path of Native's local external store)
// and, for writes the host user may not make in that store,
// DR_SERVER_CONTAINER. It exits 0 when the case passes or this SDK cannot
// express it, and 1 when it fails.

import { createHash, randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import { fromEnvelope, type FetchFunction, type LongDecoding } from '@durable-workflow/sdk';
import { Client } from '@durable-workflow/sdk/client';
import { replay, type HistoryEvent } from '@durable-workflow/sdk/testing';
import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { defineActivity, defineSignal, defineUpdate, defineWorkflow, withActivityOptions } from '@durable-workflow/sdk/workflow';

import { systemCommand } from '../support.ts';
import { type CaseReport, emptyReport, evaluate, eventKeys, type FaultView, isTerminal, notSupported, prefixThrough, tamper, throughHandOut, codecCode } from './report.ts';

const endpoint = required('DW_ENDPOINT');
const token = required('DW_AUTH_TOKEN');
const prefix = process.env['DR_PREFIX'] || 'decode-recovery';
const externalRoot = process.env['DR_EXTERNAL_ROOT'] ?? '';
const serverContainer = process.env['DR_SERVER_CONTAINER'] ?? '';

/** long_max from the shared Avro golden vectors. */
const LONG_MAX = 9223372036854775807n;
/** map_keys_0_1 from the shared Avro golden vectors. */
const GOLDEN_MAP = { '0': 'zero', '1': 'one' };
const UNSAFE_LONG = { golden_case: 'long_max', blob: 'wwHioz3/VYAiNwT+//////////8B' };
const MAP_PAYLOAD = { golden_case: 'map_keys_0_1', blob: 'wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==' };
const LONG_BINDING = { incompatible: "worker longs: 'number'", compatible: "worker longs: 'bigint'" };

const MAP_NOT_SUPPORTED =
  'TypeScript workflow code declares no payload type: every well-formed Avro map, including map_keys_0_1, decodes into a plain ' +
  'object, so no TypeScript worker refuses this payload. The codec refusal TypeScript has, a long beyond 2^53 - 1 decoded with ' +
  "longs: 'number', runs at the same boundary as ";

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`${name} is required`);
  }
  return value;
}

// ------------------------------------------------------------ control plane

async function api(method: string, path: string, body?: unknown): Promise<Record<string, unknown>> {
  const response = await fetch(endpoint + path, {
    method,
    headers: {
      authorization: `Bearer ${token}`,
      'x-durable-workflow-control-plane-version': '2',
      accept: 'application/json',
      ...(body === undefined ? {} : { 'content-type': 'application/json' }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const text = await response.text();
  if (!response.ok) {
    throw new Error(`${method} ${path}: ${response.status} ${text.slice(0, 400)}`);
  }
  return text === '' ? {} : (JSON.parse(text) as Record<string, unknown>);
}

function runPath(workflowId: string, runId: string): string {
  return `/api/workflows/${encodeURIComponent(workflowId)}/runs/${encodeURIComponent(runId)}`;
}

interface Event {
  sequence: number;
  event_type: string;
  payload: unknown;
}

async function history(workflowId: string, runId: string): Promise<Event[]> {
  const answer = await api('GET', `${runPath(workflowId, runId)}/history`);
  return (Array.isArray(answer['events']) ? answer['events'] : []) as Event[];
}

function runStatus(description: Record<string, unknown>): string | null {
  const status = description['status'] ?? (description['run'] as Record<string, unknown> | undefined)?.['status'];
  return typeof status === 'string' ? status : null;
}

function count(events: readonly Event[], type: string): number {
  return events.filter((event) => event.event_type === type).length;
}

function sequenceOf(events: readonly Event[], type: string): number | null {
  return events.find((event) => event.event_type === type)?.sequence ?? null;
}

async function waitForEvent(workflowId: string, runId: string, types: readonly string[], timeoutMs = 30_000): Promise<Event[]> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const events = await history(workflowId, runId);
    if (types.some((type) => count(events, type) > 0)) {
      return events;
    }
    if (Date.now() > deadline) {
      throw new Error(`no ${types.join(' or ')} event within ${timeoutMs} ms`);
    }
    await sleep(200);
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ------------------------------------------------------------ fault capture

interface RawFault {
  task_id: string;
  body: Record<string, unknown>;
  status: number;
  /** When the request was sent. The Server counts the pause from a moment after it. */
  at: number;
}

/**
 * The incompatible worker's `fetch`: records each workflow task a poll
 * returned and each workflow-task fault the worker sent, with Native's answer.
 */
class FaultRecorder {
  readonly polls: Array<{ task_id: string; lease_owner: string | null; workflow_task_attempt: number | null; at: number }> = [];
  readonly faults: RawFault[] = [];
  readonly #started: number;
  #wake: (() => void) | null = null;

  constructor(started: number) {
    this.#started = started;
  }

  readonly fetch: FetchFunction = async (input, init) => {
    const sent = Date.now() - this.#started;
    const response = await fetch(input, init);
    const path = new URL(input).pathname;
    if (path.endsWith('/worker/workflow-tasks/poll') && response.ok) {
      const task = (JSON.parse(await response.clone().text()) as Record<string, unknown>)['task'] as Record<string, unknown> | null | undefined;
      if (task !== null && typeof task === 'object' && typeof task['task_id'] === 'string') {
        this.polls.push({
          task_id: task['task_id'],
          lease_owner: typeof task['lease_owner'] === 'string' ? task['lease_owner'] : null,
          workflow_task_attempt: typeof task['workflow_task_attempt'] === 'number' ? task['workflow_task_attempt'] : null,
          at: Date.now() - this.#started,
        });
      }
    }
    const fail = /\/worker\/workflow-tasks\/([^/]+)\/fail$/.exec(path);
    if (fail !== null) {
      const body = JSON.parse(String(init.body)) as Record<string, unknown>;
      const failure = (body['failure'] ?? {}) as Record<string, unknown>;
      // A task that only waits for history is not a fault.
      if (failure['type'] !== 'WorkflowTaskWaitingForHistory') {
        this.faults.push({ task_id: decodeURIComponent(fail[1] as string), body, status: response.status, at: sent });
        this.#wake?.();
      }
    }
    return response;
  };

  async next(index: number, deadline: number): Promise<RawFault> {
    while (this.faults.length <= index) {
      if (Date.now() > deadline) {
        throw new Error(`observed ${this.faults.length} workflow-task faults`);
      }
      await new Promise<void>((resolve) => {
        this.#wake = resolve;
        setTimeout(resolve, 250);
      });
    }
    return this.faults[index] as RawFault;
  }

  pollFor(fault: RawFault): { lease_owner: string | null; workflow_task_attempt: number | null; at: number } | null {
    const attempt = fault.body['workflow_task_attempt'];
    return [...this.polls].reverse().find((poll) => poll.task_id === fault.task_id && poll.workflow_task_attempt === attempt) ?? null;
  }
}

/** Waits for two faults and records Native's view after each one. */
async function faultTwice(report: CaseReport, recorder: FaultRecorder, committed: readonly string[], workflowId: string, runId: string): Promise<void> {
  const deadline = Date.now() + 90_000;
  for (let index = 0; index < 2; index += 1) {
    const raw = await recorder.next(index, deadline);
    const description = await api('GET', runPath(workflowId, runId));
    const retry = (description['workflow_task_retry'] ?? {}) as Record<string, unknown>;
    const events = await history(workflowId, runId);
    const failure = (raw.body['failure'] ?? {}) as Record<string, unknown>;
    const polled = recorder.pollFor(raw);
    const message = typeof failure['message'] === 'string' ? failure['message'] : null;
    const view: FaultView = {
      task_id: raw.task_id,
      polled: { lease_owner: polled?.lease_owner ?? null, workflow_task_attempt: polled?.workflow_task_attempt ?? null },
      lease_owner: typeof raw.body['lease_owner'] === 'string' ? raw.body['lease_owner'] : null,
      workflow_task_attempt: typeof raw.body['workflow_task_attempt'] === 'number' ? raw.body['workflow_task_attempt'] : null,
      status: raw.status,
      type: typeof failure['type'] === 'string' ? failure['type'] : null,
      reason: typeof failure['reason'] === 'string' ? failure['reason'] : null,
      sequence: typeof failure['sequence'] === 'number' ? failure['sequence'] : null,
      message,
      codec_error: codecCode(message),
      at_ms: raw.at,
      consecutive_fault_count: typeof retry['consecutive_fault_count'] === 'number' ? retry['consecutive_fault_count'] : null,
      available_at: typeof retry['available_at'] === 'string' ? retry['available_at'] : null,
      run_status: runStatus(description),
      history_unchanged: isDeepStrictEqual(eventKeys(events), committed),
    };
    report.faults.push(view);
    if (index === 1) {
      const first = report.faults[0] as FaultView;
      report.second_attempt_delay_ms = polled === null ? null : polled.at - first.at_ms;
    }
  }
}

// ------------------------------------------------------------ workers

interface Running {
  stop(): Promise<void>;
}

function start(worker: Worker): Running {
  const controller = new AbortController();
  const done = worker.run({ signal: controller.signal }).catch((error: unknown) => {
    process.stderr.write(`worker ${worker.workerId} stopped: ${String(error)}\n`);
  });
  return {
    async stop() {
      controller.abort();
      await done;
    },
  };
}

function workerOptions(queue: string, role: string, longs: LongDecoding) {
  return { endpoint, token, taskQueue: queue, workerId: `${queue}-${role}-${randomUUID().slice(0, 8)}`, longs, pollTimeoutSeconds: 5 };
}

function runIdOf(handle: { runId: string | null }): string {
  if (handle.runId === null) {
    throw new Error('Native did not return the run id');
  }
  return handle.runId;
}

function client(): Client {
  return new Client({ endpoint, token, longs: 'bigint' });
}

// ------------------------------------------------------------ external store

interface ReferenceSite {
  sha256: string;
}

function externalReferences(value: unknown, found: ReferenceSite[] = []): ReferenceSite[] {
  if (Array.isArray(value)) {
    value.forEach((item) => externalReferences(item, found));
  } else if (value !== null && typeof value === 'object') {
    const object = value as Record<string, unknown>;
    if (typeof object['reference_id'] === 'string' && typeof object['sha256'] === 'string' && /^[0-9a-f]{64}$/.test(object['sha256'])) {
      found.push({ sha256: object['sha256'] });
    }
    Object.values(object).forEach((item) => externalReferences(item, found));
  }
  return found;
}

/** Native's local store keeps each object by content address: avro/<sha[:2]>/<sha>. */
function storedObject(sha256: string): string {
  return join(externalRoot, 'avro', sha256.slice(0, 2), sha256);
}

function writeStored(path: string, bytes: Uint8Array): void {
  try {
    writeFileSync(path, bytes);
  } catch (error) {
    if (serverContainer === '') {
      throw error;
    }
    // The object belongs to the Server's user; rewrite it from inside the container.
    const inside = `/external/${path.slice(externalRoot.length).replace(/^\/+/, '')}`;
    execFileSync(systemCommand('docker'), ['exec', '-i', serverContainer, 'sh', '-c', `cat > '${inside}'`], { input: bytes });
  }
}

/** Replaces each external envelope with the stored bytes it names, after checking their SHA-256. */
function inlineExternal(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map(inlineExternal);
  }
  if (value === null || typeof value !== 'object') {
    return value;
  }
  const object = value as Record<string, unknown>;
  const reference = object['external_payload'] as Record<string, unknown> | undefined;
  if (reference !== undefined && typeof reference['sha256'] === 'string') {
    const bytes = readFileSync(storedObject(reference['sha256']));
    if (createHash('sha256').update(bytes).digest('hex') !== reference['sha256']) {
      throw new Error(`stored object ${reference['sha256']} does not match its reference`);
    }
    return { codec: object['codec'] ?? 'avro', blob: bytes.toString('utf8') };
  }
  return Object.fromEntries(Object.entries(object).map(([key, item]) => [key, inlineExternal(item)]));
}

// ------------------------------------------------------------ offline replay

async function replayOffline(
  report: CaseReport,
  definition: Parameters<typeof replay>[0],
  workflowId: string,
  runId: string,
  expected: unknown,
): Promise<void> {
  try {
    const bundle = await api('GET', `${runPath(workflowId, runId)}/history/export`);
    const listed = (bundle['history_events'] ?? bundle['events'] ?? (bundle['history'] as Record<string, unknown> | undefined)?.['events']) as unknown;
    if (!Array.isArray(listed) || listed.length === 0) {
      throw new Error(`the export carries no events (keys ${Object.keys(bundle).join(', ')})`);
    }
    const events = (inlineExternal(listed) as Array<Record<string, unknown>>).map((event) => ({
      ...event,
      event_type: event['event_type'] ?? event['type'],
    })) as unknown as HistoryEvent[];
    const result = await replay(definition, events, { decodePayload: (payload) => fromEnvelope(payload, { longs: 'bigint' }) });
    if (result.outcome !== 'completed') {
      throw new Error(`replay ended ${result.outcome}: ${JSON.stringify(result, (_, item: unknown) => (typeof item === 'bigint' ? String(item) : item)).slice(0, 300)}`);
    }
    if (!isDeepStrictEqual(result.result, expected)) {
      throw new Error('replay returned a different result');
    }
    if (result.steps.some((step) => step.kind === 'command')) {
      throw new Error('replay of the completed history produced new commands');
    }
    report.offline_replay = 'pass';
  } catch (error) {
    report.offline_replay = `error: ${String(error).slice(0, 400)}`;
  }
}

// ------------------------------------------------------------ cases

type Boundary = 'activity' | 'signal' | 'child' | 'update' | 'external';

interface CaseSpec {
  id: string;
  boundary: string;
  kind: Boundary;
  faultEvent: string;
  /** The fixture case these inputs come from, and the code it names. */
  fixtureCode: string | null;
  notes: string[];
}

const SUPPORTED: Record<string, CaseSpec> = {
  update_input: {
    id: 'update_input',
    boundary: 'committed_update_input',
    kind: 'update',
    faultEvent: 'UpdateAccepted',
    fixtureCode: 'value_kind_mismatch',
    notes: [
      "The committed update input is the fixture's long_max payload. TypeScript binds no payload type, so the incompatible worker " +
        "decodes longs as numbers and refuses long_max as unsafe_integer; the compatible worker decodes longs as bigints.",
    ],
  },
  external_payload: {
    id: 'external_payload',
    boundary: 'external_payload_integrity',
    kind: 'external',
    faultEvent: 'ActivityCompleted',
    fixtureCode: 'external_payload_sha256_mismatch',
    notes: [
      'TypeScript verifies a fetched object itself and reports a digest or size mismatch as external_payload_integrity_mismatch, ' +
        'the code Go and Native use for the condition the fixture names external_payload_sha256_mismatch.',
    ],
  },
  activity_result_unsafe_long: {
    id: 'activity_result_unsafe_long',
    boundary: 'activity_result',
    kind: 'activity',
    faultEvent: 'ActivityCompleted',
    fixtureCode: null,
    notes: ['An additional codec-level case at the activity_result boundary with the long_max payload.'],
  },
  signal_input_unsafe_long: {
    id: 'signal_input_unsafe_long',
    boundary: 'signal_input',
    kind: 'signal',
    faultEvent: 'SignalReceived',
    fixtureCode: null,
    notes: ['An additional codec-level case at the signal_input boundary with the long_max payload.'],
  },
  child_result_unsafe_long: {
    id: 'child_result_unsafe_long',
    boundary: 'child_workflow_result',
    kind: 'child',
    faultEvent: 'ChildRunCompleted',
    fixtureCode: null,
    notes: ['An additional codec-level case at the child_workflow_result boundary with the long_max payload.'],
  },
};

const UNSUPPORTED: Record<string, { boundary: string; instead: string }> = {
  activity_result: { boundary: 'activity_result', instead: 'activity_result_unsafe_long' },
  signal_input: { boundary: 'signal_input', instead: 'signal_input_unsafe_long' },
  child_result: { boundary: 'child_workflow_result', instead: 'child_result_unsafe_long' },
};

/** The case ids, in the order run.sh runs them. */
const CASES = ['activity_result', 'signal_input', 'update_input', 'child_result', 'external_payload', ...Object.keys(SUPPORTED).filter((id) => id.endsWith('_unsafe_long'))];

async function runCase(spec: CaseSpec): Promise<CaseReport> {
  const report: CaseReport = { ...emptyReport(spec.id, spec.boundary), notes: [...spec.notes] };
  const external = spec.kind === 'external';
  report.binding = external ? null : LONG_BINDING;
  report.payload = external ? MAP_PAYLOAD : { ...UNSAFE_LONG, ...(spec.kind === 'signal' || spec.kind === 'update' ? { value_pointer: '/arguments/0' } : {}) };
  report.codec_error = { expected: external ? 'external_payload_integrity_mismatch' : 'unsafe_integer', fixture: spec.fixtureCode };
  report.fault_event = spec.faultEvent;
  const expected: unknown = external ? GOLDEN_MAP : LONG_MAX;
  const started = Date.now();
  const suffix = randomUUID().slice(0, 8);
  const queue = `${prefix}-${spec.id.replaceAll('_', '-')}-${suffix}`;
  const workflowId = queue;
  report.workflow_id = workflowId;

  let executions = 0;
  const produce = defineActivity<[], unknown>(`dr.${spec.id}.produce`);
  const produced = implementActivity(produce, async () => {
    executions += 1;
    return external ? GOLDEN_MAP : LONG_MAX;
  });
  const value = defineSignal<[unknown]>(`dr.${spec.id}.value`);
  const set = defineUpdate<[unknown], unknown>(`dr.${spec.id}.set`);
  const child = defineWorkflow(`dr.${spec.id}.child`, async () => LONG_MAX);
  const definition = defineWorkflow(
    `dr.${spec.id}`,
    async (ctx): Promise<unknown> => {
      switch (spec.kind) {
        case 'activity':
        case 'external': {
          const result = await ctx.activity(withActivityOptions(produce, { taskQueue: `${queue}-activities`, startToCloseTimeout: 30 }));
          await ctx.sleep(1);
          return result;
        }
        case 'signal': {
          const [received] = await ctx.waitForSignal(value);
          await ctx.sleep(1);
          return received;
        }
        case 'child': {
          const result = await ctx.child(child, { taskQueue: `${queue}-children`, workflowId: `${workflowId}-child` });
          await ctx.sleep(1);
          return result;
        }
        case 'update': {
          let current: unknown = null;
          ctx.setUpdateHandler(set, (next) => {
            current = next;
            return next;
          });
          await ctx.sleep(4);
          return current;
        }
      }
    },
    { signals: [value], updates: [set] },
  );

  const auxiliary: Running[] = [];
  const running: Running[] = [];
  try {
    if (external) {
      await api('PUT', '/api/namespaces/default/external-storage', {
        driver: 'local',
        enabled: true,
        threshold_bytes: 16,
        config: { uri: 'file:///external' },
      });
    }
    const activityWorker = () =>
      start(new Worker({ ...workerOptions(`${queue}-activities`, 'activities', 'bigint'), activities: [produced], ...(external ? { externalPayloads: { offload: true } } : {}) }));
    if (spec.kind === 'activity') {
      auxiliary.push(activityWorker());
    }
    if (spec.kind === 'child') {
      auxiliary.push(start(new Worker({ ...workerOptions(`${queue}-children`, 'children', 'bigint'), workflows: [child] })));
    }
    const sdk = client();
    const recorder = new FaultRecorder(started);
    const incompatible = () => new Worker({ ...workerOptions(queue, 'incompatible', external ? 'bigint' : 'number'), workflows: [definition], fetch: recorder.fetch });
    const compatible = (role: string) => new Worker({ ...workerOptions(queue, role, 'bigint'), workflows: [definition] });

    let firstWorker: Running | null = null;
    let handle;
    let committed: string[];
    if (spec.kind === 'update') {
      // The compatible worker accepts and completes the update. After the
      // timer fires, the incompatible worker replays the run cold and cannot
      // decode the committed update input.
      const warm = start(compatible('compatible-first'));
      running.push(warm);
      handle = await sdk.start(definition, { workflowId, taskQueue: queue });
      report.run_id = runIdOf(handle);
      await waitForEvent(workflowId, runIdOf(handle), ['TimerScheduled']);
      const answer = await handle.update(set, [LONG_MAX], { signal: AbortSignal.timeout(30_000) });
      if (answer !== LONG_MAX) {
        report.notes.push('the update did not return the long it was sent');
      }
      await waitForEvent(workflowId, runIdOf(handle), ['UpdateCompleted']);
      await warm.stop();
      const events = await waitForEvent(workflowId, runIdOf(handle), ['TimerFired'], 15_000);
      report.fault_sequence = sequenceOf(events, 'UpdateAccepted');
      committed = eventKeys(events);
      report.notes.push(`history committed through ${events.at(-1)?.sequence} before the faults`);
      firstWorker = start(incompatible());
      running.push(firstWorker);
    } else if (external) {
      // A worker that read the intact object keeps the run warm and never
      // fetches it again. So one worker schedules the activity and stops, the
      // activity completes with no workflow worker polling, and the faulting
      // worker starts after the stored object is altered.
      const scheduler = start(compatible('scheduler'));
      running.push(scheduler);
      handle = await sdk.start(definition, { workflowId, taskQueue: queue });
      report.run_id = runIdOf(handle);
      await waitForEvent(workflowId, runIdOf(handle), ['ActivityScheduled']);
      await scheduler.stop();
      auxiliary.push(activityWorker());
      const events = await waitForEvent(workflowId, runIdOf(handle), [spec.faultEvent]);
      report.fault_sequence = sequenceOf(events, spec.faultEvent);
      committed = prefixThrough(events, report.fault_sequence as number);
    } else {
      firstWorker = start(incompatible());
      running.push(firstWorker);
      handle = await sdk.start(definition, { workflowId, taskQueue: queue });
      report.run_id = runIdOf(handle);
      if (spec.kind === 'signal') {
        await waitForEvent(workflowId, runIdOf(handle), ['SignalWaitOpened', 'ConditionWaitOpened'], 10_000).catch(() => undefined);
        await handle.signal(value, LONG_MAX);
      }
      const signal = spec.kind === 'signal';
      const events = await waitForEvent(workflowId, runIdOf(handle), [signal ? 'MessageCursorAdvanced' : spec.faultEvent]);
      report.fault_sequence = sequenceOf(events, spec.faultEvent);
      committed = (signal ? throughHandOut : prefixThrough)(events, report.fault_sequence as number);
    }
    const runId = runIdOf(handle);
    let original: Uint8Array | null = null;
    let object = '';
    if (external) {
      const event = (await history(workflowId, runId)).find((item) => item.sequence === report.fault_sequence);
      const [site] = externalReferences(event?.payload);
      if (site === undefined) {
        throw new Error('the activity result was not stored by reference');
      }
      object = storedObject(site.sha256);
      if (!existsSync(object)) {
        throw new Error(`no stored object at ${object}`);
      }
      original = Uint8Array.from(readFileSync(object));
      writeStored(object, tamper(original));
      report.notes.push(`altered one byte of stored object ${site.sha256}`);
    }

    if (firstWorker === null) {
      firstWorker = start(incompatible());
      running.push(firstWorker);
    }
    await faultTwice(report, recorder, committed, workflowId, runId);
    await firstWorker.stop();
    if (external && original !== null) {
      writeStored(object, original);
      report.notes.push('restored the stored object');
    }
    running.push(start(compatible('compatible')));
    const result = await handle.result({ signal: AbortSignal.timeout(60_000) }).catch((error: unknown) => {
      report.notes.push(`result: ${String(error).slice(0, 300)}`);
      return undefined;
    });
    report.result_matches = isDeepStrictEqual(result, expected);
    report.final_status = runStatus(await api('GET', runPath(workflowId, runId)));
    const final = await history(workflowId, runId);
    const through = Number(committed.at(-1)?.split(':')[0] ?? 0);
    report.prefix_preserved = isDeepStrictEqual(prefixThrough(final, through), committed) && report.faults.every((fault) => fault.history_unchanged);
    switch (spec.kind) {
      case 'activity':
      case 'external':
        report.settled_work = { activity_executions: executions, activity_scheduled_events: count(final, 'ActivityScheduled'), activity_completed_events: count(final, 'ActivityCompleted') };
        report.expected_settled_work = { activity_executions: 1, activity_scheduled_events: 1, activity_completed_events: 1 };
        break;
      case 'signal':
        report.settled_work = { signal_received_events: count(final, 'SignalReceived') };
        report.expected_settled_work = { signal_received_events: 1 };
        break;
      case 'child':
        report.settled_work = { child_scheduled_events: count(final, 'ChildWorkflowScheduled'), child_completed_events: count(final, 'ChildRunCompleted') };
        report.expected_settled_work = { child_scheduled_events: 1, child_completed_events: 1 };
        break;
      case 'update':
        report.settled_work = { update_accepted_events: count(final, 'UpdateAccepted'), update_completed_events: count(final, 'UpdateCompleted') };
        report.expected_settled_work = { update_accepted_events: 1, update_completed_events: 1 };
        break;
    }
    await replayOffline(report, definition as Parameters<typeof replay>[0], workflowId, runId, expected);
  } catch (error) {
    report.notes.push(`error: ${String(error).slice(0, 600)}`);
  } finally {
    for (const worker of [...running, ...auxiliary]) {
      await worker.stop();
    }
  }
  return evaluate(report);
}

function toJson(report: CaseReport): string {
  return JSON.stringify(report, (_, item: unknown) => (typeof item === 'bigint' ? item.toString() : item), 2);
}

const id = process.argv[2] ?? '';
let report: CaseReport;
if (id in UNSUPPORTED) {
  const { boundary, instead } = UNSUPPORTED[id] as { boundary: string; instead: string };
  report = notSupported(id, boundary, `${MAP_NOT_SUPPORTED}${instead}.`);
} else if (id in SUPPORTED) {
  report = await runCase(SUPPORTED[id] as CaseSpec);
} else {
  process.stderr.write(`usage: driver.ts ${CASES.join('|')}\n`);
  process.exit(2);
}
process.stdout.write(`${toJson(report)}\n`);
process.exit(report.status === 'fail' ? 1 : 0);
