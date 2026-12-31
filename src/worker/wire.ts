// Workflow task commands as they go to the Server.

import { encodeStreamItem } from '../streams.ts';
import { encodeArguments, toEnvelope } from '../transport/payload.ts';
import type { Command } from '../workflow/protocol.ts';

/** Translates one engine step into a workflow-task command, encoding payloads at the wire boundary. */
export function toWireCommand(command: Command, taskIdentity?: string): Record<string, unknown> {
  const wire: Record<string, unknown> = { ...command };
  switch (command.type) {
    case 'schedule_activity':
    case 'start_child_workflow':
    case 'continue_as_new':
    case 'record_local_activity':
    case 'signal_external_workflow':
      // A local activity's `result` and `failure_details` are already the
      // envelopes the worker encoded when it ran the activity.
      wire['arguments'] = encodeArguments((command['arguments'] as unknown[] | undefined) ?? []);
      break;
    case 'start_service_operation':
      wire['request_payload'] = encodeArguments((command['request_payload'] as unknown[] | undefined) ?? []);
      break;
    case 'complete_workflow':
    case 'complete_update':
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
