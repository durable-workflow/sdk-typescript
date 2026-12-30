// Records and checks the cross-release replay cases with the installed SDK
// against a running Native Server (DW_ENDPOINT, DW_AUTH_TOKEN):
//
//   node driver.ts write CASE DIR          the writer: run the case until its checkpoint, then stop
//   node driver.ts resume CASE DIR         a fresh reader: finish the original run and export it
//   node driver.ts replay CASE EXPORT      offline replay of a completed export
//   node driver.ts mismatch-live DIR       a fresh reader on the reordered checkpoint
//   node driver.ts mismatch-offline EXPORT offline replay of the reordered export
//
// `write` stops its workflow worker before the checkpoint event, so the
// checkpoint is recorded while no workflow worker runs and `resume` reads it
// in a new process. run.sh orchestrates the cases and builds the set.

import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import { encodeArguments, fromEnvelope, type FetchFunction } from '@durable-workflow/sdk';
import { Client } from '@durable-workflow/sdk/client';
import { replay, type HistoryEvent } from '@durable-workflow/sdk/testing';
import { Worker, type ActivityImplementation } from '@durable-workflow/sdk/worker';
import type { WorkflowDefinition } from '@durable-workflow/sdk/workflow';

import { activities, answer, CASES, caseQueue, decide, firstOnly, REORDER, SAGA_CHILD_QUEUE, sagaChild, UPDATE_REQUEST_ID, type ReplayCase } from './cases.ts';

const endpoint = required('DW_ENDPOINT').replace(/\/+$/, '');
const token = required('DW_AUTH_TOKEN');
const connection = { endpoint, token };
const client = new Client(connection);
const TIMEOUT_MS = 60_000;

function required(name: string): string {
  const value = process.env[name];
  if (value === undefined || value === '') {
    throw new Error(`set ${name}`);
  }
  return value;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function readJson(path: string): Record<string, unknown> {
  return JSON.parse(readFileSync(path, 'utf8')) as Record<string, unknown>;
}

function writeJson(path: string, value: unknown): void {
  writeFileSync(path, `${JSON.stringify(value, null, 2)}\n`);
}

function caseNamed(name: string | undefined): ReplayCase {
  const found = name === undefined ? undefined : CASES[name];
  if (found === undefined) {
    throw new Error(`unknown case ${String(name)}`);
  }
  return found;
}

// ------------------------------------------------------------ Native

async function api(method: string, path: string, body?: unknown): Promise<{ status: number; text: string }> {
  const response = await fetch(`${endpoint}/api${path}`, {
    method,
    headers: {
      authorization: `Bearer ${token}`,
      'x-durable-workflow-control-plane-version': '2',
      accept: 'application/json',
      ...(body === undefined ? {} : { 'content-type': 'application/json' }),
    },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  return { status: response.status, text: await response.text() };
}

function runPath(workflowId: string, runId: string): string {
  return `/workflows/${encodeURIComponent(workflowId)}/runs/${encodeURIComponent(runId)}`;
}

interface Event {
  sequence: number;
  event_type: string;
  payload: Record<string, unknown>;
}

async function history(workflowId: string, runId: string): Promise<Event[]> {
  return (await client.handle(workflowId, runId).history()) as unknown as Event[];
}

/** `Type` or `Type:activity_type`. */
function matches(event: Event, selector: string): boolean {
  const [type, activity] = selector.split(':');
  return event.event_type === type && (activity === undefined || event.payload['activity_type'] === activity);
}

async function waitFor(workflowId: string, runId: string, selector: string): Promise<Event[]> {
  const deadline = Date.now() + TIMEOUT_MS;
  for (;;) {
    const events = await history(workflowId, runId);
    if (events.some((event) => matches(event, selector))) {
      return events;
    }
    if (Date.now() > deadline) {
      throw new Error(`${workflowId} recorded no ${selector} within ${TIMEOUT_MS} ms`);
    }
    await sleep(200);
  }
}

/** The portable export, byte for byte as Native served it. */
async function exportHistory(workflowId: string, runId: string, path: string): Promise<Record<string, unknown>> {
  const answer = await api('GET', `${runPath(workflowId, runId)}/history/export`);
  if (answer.status !== 200) {
    throw new Error(`export ${workflowId}: HTTP ${answer.status} ${answer.text.slice(0, 300)}`);
  }
  writeFileSync(path, answer.text);
  return JSON.parse(answer.text) as Record<string, unknown>;
}

/** Runs a worker until `stop` resolves, then drains it. */
async function withWorker<T>(
  options: { workflows?: readonly WorkflowDefinition<readonly never[], unknown>[]; activities?: readonly ActivityImplementation<readonly never[], unknown>[]; taskQueue: string; fetch?: FetchFunction },
  body: () => Promise<T>,
): Promise<T> {
  const worker = new Worker({ ...connection, ...options });
  const controller = new AbortController();
  const running = worker.run({ signal: controller.signal });
  let value: T;
  try {
    value = await body();
  } catch (error) {
    controller.abort();
    await running.catch(() => undefined);
    throw error;
  }
  controller.abort();
  await running;
  return value;
}

// ------------------------------------------------------------ write and resume

interface Checkpoint {
  workflow_id: string;
  run_id: string;
  checkpoint_history_sequence: number;
  update_id?: string;
  child_workflow_id?: string;
  child_run_id?: string;
}

async function write(fixture: ReplayCase, directory: string): Promise<void> {
  const taskQueue = caseQueue(fixture.name);
  const workflowId = taskQueue;
  const workflows = [fixture.workflow] as unknown as WorkflowDefinition<readonly never[], unknown>[];
  const reorder = fixture.name === REORDER;
  // The writer's workflow worker runs until the event before the checkpoint.
  const handle = await withWorker({ taskQueue, workflows, ...(reorder ? { activities: firstOnly } : {}) }, async () => {
    const started = await client.start(fixture.workflow, { workflowId, taskQueue, args: [fixture.input], duplicatePolicy: 'fail' });
    await waitFor(workflowId, started.runId as string, fixture.writerUntil);
    return started;
  });
  const runId = handle.runId as string;
  const checkpoint: Checkpoint = { workflow_id: workflowId, run_id: runId, checkpoint_history_sequence: 0 };
  // The checkpoint event is recorded with no workflow worker running.
  if (fixture.between === 'activity') {
    await withWorker({ taskQueue, activities }, () => waitFor(workflowId, runId, fixture.checkpoint));
  } else if (fixture.between === 'child') {
    const workflows = [sagaChild] as unknown as WorkflowDefinition<readonly never[], unknown>[];
    await withWorker({ taskQueue: SAGA_CHILD_QUEUE, workflows }, () => waitFor(workflowId, runId, fixture.checkpoint));
  } else if (fixture.between === 'update') {
    const admitted = await api('POST', `/workflows/${encodeURIComponent(workflowId)}/update/${encodeURIComponent(decide.name)}`, {
      request_id: UPDATE_REQUEST_ID,
      input: encodeArguments([fixture.update]),
      wait_for: 'accepted',
    });
    const body = JSON.parse(admitted.text) as Record<string, unknown>;
    if (admitted.status >= 300 || typeof body['update_id'] !== 'string') {
      throw new Error(`the Server did not admit the update: HTTP ${admitted.status} ${admitted.text.slice(0, 300)}`);
    }
    checkpoint.update_id = body['update_id'];
  }
  const events = await waitFor(workflowId, runId, fixture.checkpoint);
  const recorded = events.find((event) => matches(event, fixture.checkpoint)) as Event;
  checkpoint.checkpoint_history_sequence = recorded.sequence;
  if (fixture.between === 'child') {
    const scheduled = events.find((event) => event.event_type === 'ChildWorkflowScheduled') as Event;
    checkpoint.child_workflow_id = String(scheduled.payload['child_workflow_instance_id']);
    checkpoint.child_run_id = String(scheduled.payload['child_workflow_run_id']);
  }
  writeJson(join(directory, 'prefix.json'), events.filter((event) => event.sequence <= recorded.sequence));
  writeJson(join(directory, 'checkpoint.json'), checkpoint);
  console.log(JSON.stringify({ case: fixture.name, writer: 'stopped', ...checkpoint }));
}

async function resume(fixture: ReplayCase, directory: string): Promise<void> {
  const checkpoint = readJson(join(directory, 'checkpoint.json')) as unknown as Checkpoint;
  const { workflow_id: workflowId, run_id: runId } = checkpoint;
  const handle = client.handle<string>(workflowId, runId);
  const workflows = [fixture.workflow] as unknown as WorkflowDefinition<readonly never[], unknown>[];
  const result = await withWorker({ taskQueue: caseQueue(fixture.name), workflows, activities }, async () => {
    if (fixture.update !== undefined) {
      // The same request as the writer's admitted one, by workflow id, returns its outcome.
      const applied = await client.handle<string>(workflowId).update(decide, [fixture.update], { requestId: UPDATE_REQUEST_ID });
      if (applied !== fixture.result) {
        throw new Error(`the admitted update returned ${JSON.stringify(applied)}`);
      }
    }
    if (fixture.signal !== undefined) {
      await handle.signal(answer, fixture.signal);
    }
    return handle.result({ pollIntervalMs: 250, signal: AbortSignal.timeout(TIMEOUT_MS) });
  });
  if (result !== fixture.result) {
    throw new Error(`${fixture.name} completed with ${JSON.stringify(result)}, not ${JSON.stringify(fixture.result)}`);
  }
  const bundle = await exportHistory(workflowId, runId, join(directory, 'history.json'));
  const events = (bundle['history_events'] ?? []) as Array<Record<string, unknown>>;
  const prefix = readJson(join(directory, 'prefix.json')) as unknown as Event[];
  const exported = events.slice(0, prefix.length).map((event) => [event['sequence'], event['type']]);
  if (!isDeepStrictEqual(exported, prefix.map((event) => [event.sequence, event.event_type]))) {
    throw new Error(`${fixture.name}: the completed history changed the writer's prefix`);
  }
  for (const type of [...fixture.events, 'WorkflowCompleted']) {
    if (!events.some((event) => event['type'] === type)) {
      throw new Error(`${fixture.name}: the completed history has no ${type}`);
    }
  }
  if (bundle['history_complete'] !== true) {
    throw new Error(`${fixture.name}: the export is incomplete`);
  }
  if (checkpoint.update_id !== undefined) {
    const updates = events.filter((event) => event['type'] === 'UpdateCompleted');
    if (updates.length !== 1 || (updates[0]?.['payload'] as Record<string, unknown>)['update_id'] !== checkpoint.update_id) {
      throw new Error('update-wait must complete the admitted update exactly once');
    }
  }
  if (checkpoint.child_workflow_id !== undefined) {
    await exportHistory(checkpoint.child_workflow_id, checkpoint.child_run_id as string, join(directory, 'child.history.json'));
  }
  console.log(JSON.stringify({ case: fixture.name, reader: 'completed', workflow_id: workflowId, run_id: runId, result }));
}

// ------------------------------------------------------------ offline replay

/** Offline replay decodes recorded payloads as the worker does. */
const decoding = { decodePayload: (payload: unknown) => fromEnvelope(payload) };

function exportEvents(path: string): HistoryEvent[] {
  const bundle = readJson(path);
  const events = bundle['history_events'];
  if (!Array.isArray(events) || events.length === 0) {
    throw new Error(`${path} carries no history events`);
  }
  return events.map((event: Record<string, unknown>) => ({ ...event, event_type: event['event_type'] ?? event['type'] })) as unknown as HistoryEvent[];
}

async function replayExport(fixture: ReplayCase, path: string): Promise<void> {
  const result = await replay(fixture.workflow as unknown as WorkflowDefinition<readonly never[], unknown>, exportEvents(path), decoding);
  if (result.outcome !== 'completed' || result.result !== fixture.result || result.steps.some((step) => step.kind === 'command')) {
    throw new Error(`${fixture.name}: offline replay ended ${JSON.stringify(result).slice(0, 400)}`);
  }
  console.log(JSON.stringify({ case: fixture.name, offline_replay: 'completed', result: result.result }));
}

// ------------------------------------------------------------ reorder control

/** The worker protocol command each recorded event type answers. */
const COMMANDS: Record<string, string> = {
  ActivityScheduled: 'schedule_activity',
  TimerScheduled: 'start_timer',
  SignalWaitOpened: 'open_signal_wait',
  ConditionWaitOpened: 'open_condition_wait',
  ChildWorkflowScheduled: 'start_child_workflow',
  VersionMarkerRecorded: 'record_version_marker',
  SideEffectRecorded: 'record_side_effect',
  WorkflowCompleted: 'complete_workflow',
  WorkflowFailed: 'fail_workflow',
};

/**
 * Replays the reordered export and reports where it diverged: the history
 * sequence and command of the recorded decision, and the command the
 * replayed code authored in its place (from a replay of the history before
 * that event).
 */
async function mismatchReport(path: string): Promise<{ report: Record<string, unknown>; message: string }> {
  const fixture = caseNamed(REORDER);
  const definition = fixture.workflow as unknown as WorkflowDefinition<readonly never[], unknown>;
  const events = exportEvents(path);
  const diverged = await replay(definition, events, decoding);
  if (diverged.outcome !== 'nondeterminism') {
    throw new Error(`the reordered history replayed ${diverged.outcome}`);
  }
  const { at_sequence: atSequence, recorded_event_type: recordedType, message } = diverged.nondeterminism;
  const recorded = events.find(
    (event) => event.event_type === recordedType && (event.payload as Record<string, unknown>)['sequence'] === atSequence,
  );
  if (recorded === undefined || COMMANDS[recordedType] === undefined) {
    throw new Error(`no recorded ${recordedType} at authored sequence ${String(atSequence)}`);
  }
  const before = events.filter((event) => (event.sequence as number) < (recorded.sequence as number));
  const authored = await replay(definition, before, decoding);
  const command = authored.steps.find((step) => step.kind === 'command');
  if (authored.outcome !== 'open' || command === undefined || command.kind !== 'command') {
    throw new Error(`the history before the divergence replayed ${authored.outcome} with no new command`);
  }
  const report = {
    type: 'workflow_history_shape_mismatch',
    history_sequence: recorded.sequence,
    recorded: COMMANDS[recordedType],
    replayed: command.command.type,
  };
  return { report, message };
}

async function mismatchOffline(path: string): Promise<void> {
  const { report, message } = await mismatchReport(path);
  console.log(JSON.stringify({ ...report, message }));
}

/**
 * A fresh worker reads the reordered checkpoint. It must fail the workflow
 * task as nondeterministic with the offline replayer's divergence, and
 * Native must keep the run open with the checkpoint prefix unchanged. From
 * 0.5.5 on, a worker's message goes on with what to do about the divergence.
 */
async function mismatchLive(directory: string): Promise<void> {
  const fixture = caseNamed(REORDER);
  const checkpoint = readJson(join(directory, 'checkpoint.json')) as unknown as Checkpoint;
  const faults: Array<Record<string, unknown>> = [];
  const recording: FetchFunction = async (input, init) => {
    const response = await fetch(input, init);
    if (/\/worker\/workflow-tasks\/[^/]+\/fail$/.test(new URL(input).pathname)) {
      faults.push(JSON.parse(String(init.body)) as Record<string, unknown>);
    }
    return response;
  };
  const workflows = [fixture.workflow] as unknown as WorkflowDefinition<readonly never[], unknown>[];
  await withWorker({ taskQueue: caseQueue(fixture.name), workflows, activities, fetch: recording }, async () => {
    const deadline = Date.now() + TIMEOUT_MS;
    while (faults.length === 0) {
      if (Date.now() > deadline) {
        throw new Error('the reader did not fail the reordered workflow task');
      }
      await sleep(200);
    }
  });
  const failure = (faults[0]?.['failure'] ?? {}) as Record<string, unknown>;
  const offline = await mismatchReport(join(directory, 'reordered.json'));
  const message = failure['message'];
  const sameDivergence = message === offline.message || (typeof message === 'string' && message.startsWith(`${offline.message}. `));
  if (failure['type'] !== 'NondeterminismError' || failure['reason'] !== 'workflow_nondeterministic' || !sameDivergence) {
    throw new Error(`the live reader reported ${JSON.stringify(failure)}; offline replay reported ${offline.message}`);
  }
  const bundle = await exportHistory(checkpoint.workflow_id, checkpoint.run_id, join(directory, 'live-history.json'));
  const workflow = bundle['workflow'] as Record<string, unknown>;
  if (workflow['status'] !== 'running' && workflow['status'] !== 'waiting') {
    throw new Error(`the reordered run closed as ${String(workflow['status'])}`);
  }
  console.log(JSON.stringify({ ...offline.report, message: failure['message'], live: true }));
}

// ------------------------------------------------------------ main

const [command, ...rest] = process.argv.slice(2);
switch (command) {
  case 'write':
    await write(caseNamed(rest[0]), rest[1] as string);
    break;
  case 'resume':
    await resume(caseNamed(rest[0]), rest[1] as string);
    break;
  case 'replay':
    await replayExport(caseNamed(rest[0]), rest[1] as string);
    break;
  case 'mismatch-live':
    await mismatchLive(rest[0] as string);
    break;
  case 'mismatch-offline':
    await mismatchOffline(rest[0] as string);
    break;
  default:
    console.error('usage: node driver.ts write|resume CASE DIR | replay CASE EXPORT | mismatch-live DIR | mismatch-offline EXPORT');
    process.exit(2);
}
