// Workflow task commands as they go to the Server.

import { CodecError } from '../codec/errors.ts';
import { ExternalPayloadError, type PayloadSlot } from '../transport/external-payload.ts';
import { encodeStreamItem } from '../streams.ts';
import { encodeArguments, type PayloadEnvelope, toEnvelope } from '../transport/payload.ts';
import type { Command } from '../workflow/protocol.ts';
import { PAYLOAD_RETRY_MS, type WorkerContext } from './context.ts';
import type { WorkflowTask } from './workflow-tasks.ts';

/** Translates one engine step into a workflow-task command, encoding payloads at the wire boundary. */
export function toWireCommand(command: Command, taskIdentity?: string): Record<string, unknown> {
  const wire: Record<string, unknown> = { ...command };
  switch (command.type) {
    case 'schedule_activity':
    case 'start_child_workflow':
    case 'continue_as_new':
    case 'signal_external_workflow':
      wire['arguments'] = encodeArguments((command['arguments'] as unknown[] | undefined) ?? []);
      break;
    case 'record_local_activity':
      // Its `result` and `failure_details` are already the envelopes the
      // worker encoded when it ran the activity, and so are large arguments.
      if (Array.isArray(command['arguments'])) {
        wire['arguments'] = encodeArguments(command['arguments']);
      }
      break;
    case 'start_service_operation':
      wire['request_payload'] = encodeArguments((command['request_payload'] as unknown[] | undefined) ?? []);
      break;
    case 'complete_update':
      try {
        wire['result'] = toEnvelope(command['result'] ?? null);
      } catch (error) {
        if (!(error instanceof CodecError)) {
          throw error;
        }
        failUpdate(wire, 'UpdateResultNotSendable', `the update's result can't be sent: ${error.message}`);
      }
      break;
    case 'complete_workflow':
    case 'record_side_effect':
      wire['result'] = toEnvelope(command['result'] ?? null);
      if (command['workflow_stream'] !== undefined) {
        wire['workflow_stream'] = streamDirective(command['workflow_stream'] as Record<string, unknown>, taskIdentity ?? '');
      }
      break;
    case 'upsert_memo':
      wire['entries'] = toEnvelope(command['entries'] ?? {});
      break;
    case 'fail_workflow': {
      const exception: Record<string, unknown> = {
        type: command['exception_type'] ?? 'Error',
        message: command['message'],
        non_retryable: command['non_retryable'] === true,
      };
      if (command['details'] !== undefined) {
        exception['details'] = toEnvelope(command['details']);
      }
      delete wire['details'];
      wire['exception_type'] = exception['type'];
      wire['exception'] = exception;
      wire['non_retryable'] = command['non_retryable'] === true;
      break;
    }
    default:
      break;
  }
  return wire;
}

/** The directive with the keys that make a repeated completion write each item once. */
function streamDirective(directive: Record<string, unknown>, identity: string): Record<string, unknown> {
  const items = directive['items'] as Record<string, unknown>[] | undefined;
  const keys = `dw-stream:${identity}:${String(directive['command_ordinal'])}`;
  return {
    ...directive,
    command_identity: identity,
    ...(items === undefined ? {} : { items: items.map((item, index) => ({ ...encodeStreamItem(item), idempotency_key: `${keys}:${index}` })) }),
  };
}

/** The Server's limit for the encoded answer to an update or a query, inline or by reference. It is fixed. */
const MAX_ANSWER_BYTES = 262_144;

/** Why the Server doesn't take `answer`, or null. */
export function largeAnswer(kind: 'update' | 'query', answer: PayloadEnvelope): string | null {
  const bytes = answer.blob.length;
  return bytes > MAX_ANSWER_BYTES ? `the ${kind}'s encoded answer of ${bytes} bytes is larger than the Server's limit of ${MAX_ANSWER_BYTES}` : null;
}

/** Makes the completion of an update its failure. The task would fail with its result each time, and the caller would wait. */
function failUpdate(command: Record<string, unknown>, exceptionType: string, message: string): void {
  delete command['result'];
  Object.assign(command, { type: 'fail_update', message, exception_type: exceptionType, non_retryable: true });
}

/** Fails an update instead of completing it if its answer is larger than the Server takes. */
function refuseLargeAnswer(command: Record<string, unknown>): void {
  const message = largeAnswer('update', command['result'] as PayloadEnvelope);
  if (message !== null) {
    failUpdate(command, 'UpdateResultTooLarge', message);
  }
}

/** A step of a workflow has a value that no payload can hold, or that is too large for the Server. */
export class UnsendableStep extends Error {}

/** Translates the steps of a workflow task. */
export function toWireCommands(task: WorkflowTask, commands: readonly Command[]): Record<string, unknown>[] {
  return commands.map((command) => {
    try {
      return toWireCommand(command, task.workflow_command_id ?? task.task_id);
    } catch (error) {
      throw error instanceof CodecError ? new UnsendableStep(`${payloadOf(command)}: ${error.message}`) : error;
    }
  });
}

/** What the payload of a step is, for a message. */
function payloadOf(command: Command): string {
  switch (command.type) {
    case 'schedule_activity':
    case 'record_local_activity':
      return `the arguments of activity ${String(command['activity_type'])}`;
    case 'start_child_workflow':
      return `the arguments of child workflow ${String(command['workflow_type'])}`;
    case 'signal_external_workflow':
      return `the arguments of signal ${String(command['signal_name'])}`;
    case 'start_service_operation':
      return `the arguments of service operation ${String(command['operation_name'])}`;
    case 'continue_as_new':
      return 'the arguments of ctx.continueAsNew()';
    case 'complete_workflow':
      return 'the result of the workflow';
    case 'upsert_memo':
      return 'the entries of ctx.upsertMemo()';
    case 'fail_workflow':
      return 'the details of the failure';
    default:
      return 'the value of a side effect or a workflow stream';
  }
}

/**
 * The payloads of steps: the results of workflows, updates and side effects,
 * the items of streams, the arguments of what they start, and both of a local
 * activity. It fails an
 * update whose answer the Server wouldn't take.
 */
function payloadSlots(commands: readonly Record<string, unknown>[]): PayloadSlot[] {
  const slots: PayloadSlot[] = [];
  for (const command of commands) {
    switch (command['type']) {
      case 'complete_update':
        refuseLargeAnswer(command);
        slots.push({ holder: command, key: 'result' });
        break;
      case 'complete_workflow':
      case 'record_side_effect':
        slots.push({ holder: command, key: 'result' });
        break;
      case 'schedule_activity':
      case 'start_child_workflow':
      case 'continue_as_new':
      case 'signal_external_workflow':
        slots.push({ holder: command, key: 'arguments' });
        break;
      case 'record_local_activity':
        slots.push({ holder: command, key: 'arguments' }, { holder: command, key: 'result' });
        break;
      default:
        break;
    }
    const stream = command['workflow_stream'] as { items?: Record<string, unknown>[] } | undefined;
    slots.push(...(stream?.items ?? []).map((item) => ({ holder: item, key: 'payload', inline: true })));
  }
  return slots;
}

/** Runs what checks or stores the payloads of steps. */
async function sending(worker: WorkerContext, operation: string, run: () => Promise<void>): Promise<void> {
  try {
    await worker.claims.deliver(operation, performance.now() + PAYLOAD_RETRY_MS, {}, run);
  } catch (error) {
    const tooLarge = error instanceof ExternalPayloadError && (error.code === 'payload_too_large' || error.code === 'external_payload_oversized');
    throw tooLarge ? new UnsendableStep(error.message) : error;
  }
}

/** Stores the payloads of steps that the policy keeps by reference. */
export async function offloadSteps(worker: WorkerContext, body: Record<string, unknown>, commands: readonly Record<string, unknown>[]): Promise<void> {
  const slots = payloadSlots(commands);
  await sending(worker, 'store an external payload', () => worker.payloads.offload(body, slots, 'completion', { kind: 'workflow' }));
}

/** Throws if a step has a value that is too large for the Server. */
export async function checkSteps(worker: WorkerContext, commands: readonly Record<string, unknown>[]): Promise<void> {
  const slots = payloadSlots(commands);
  await sending(worker, 'read the payload limits', () => worker.payloads.check(slots));
}
