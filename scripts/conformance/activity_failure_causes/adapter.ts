// The TypeScript adapter for the cross-SDK matrix of activity failure causes
// (https://github.com/durable-workflow/.github/tree/main/conformance/failures/causes).
// It imports the SDK that scripts/conformance/install.sh installed:
//
//   node adapter.ts identity
//   node adapter.ts worker activity|workflow QUEUE
//   node adapter.ts run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
//   node adapter.ts export WORKFLOW_ID RUN_ID OUT_FILE
//   node adapter.ts replay ENVELOPE_FILE
//
// DW_REPLAY_ENDPOINT names the isolated Server and DW_REPLAY_TOKEN_FILE a
// private file with its token. Workers stop on SIGTERM.

import { randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';

import { type ActivityFailureCause, ApplicationFailure, FailureCause, fromEnvelope } from '@durable-workflow/sdk';
import { Client } from '@durable-workflow/sdk/client';
import { type HistoryEvent, replay } from '@durable-workflow/sdk/testing';
import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { ActivityFailure, defineActivity, defineWorkflow, withActivityOptions } from '@durable-workflow/sdk/workflow';

import { installedIdentity, readTokenFile } from '../support.ts';

const ENVELOPE_SCHEMA = 'durable-workflow.portable.history-export';

/** What the workflow caught, as the matrix compares it. */
interface Observed {
  exception_type: string | null;
  message: string;
  non_retryable: boolean;
  details_value: number;
  causes: readonly ActivityFailureCause[];
}

const activity = defineActivity<[Record<string, never>], never>('conformance.failure.causes.activity');

/** Fails with the shared vector: retryable in the first attempt only, over two causes. */
const failWithCauses = implementActivity(activity, (ctx) => {
  const reset = new FailureCause('Connection reset at worker\\pool.\nRetry later.', { type: 'ledger.connection_reset' });
  const busy = new FailureCause('Storage busy at "café/账本".', { type: 'ledger.storage_busy', cause: reset });
  throw new ApplicationFailure('The ledger limit was exceeded', { type: 'ledger.limit_exceeded', nonRetryable: ctx.info.attemptNumber >= 2, details: 7, cause: busy });
});

const observer = defineWorkflow('conformance.failure.causes.workflow', async (ctx, input: { activity_queue: string }): Promise<Observed> => {
  const step = withActivityOptions(activity, {
    taskQueue: input.activity_queue,
    startToCloseTimeout: 10,
    // A cause's type decides nothing, although it is listed here.
    retryPolicy: { maxAttempts: 3, backoffSeconds: [0], nonRetryableErrorTypes: ['ledger.storage_busy'] },
  });
  try {
    await ctx.activity(step, {});
  } catch (error) {
    if (error instanceof ActivityFailure) {
      return { exception_type: error.failureType, message: error.message, non_retryable: error.nonRetryable, details_value: Number(error.details), causes: error.causes };
    }
    throw error;
  }
  throw new Error('the activity completed');
});

function connection(): { endpoint: string; token: string } {
  const endpoint = process.env['DW_REPLAY_ENDPOINT'];
  if (endpoint === undefined || endpoint === '') {
    throw new Error('DW_REPLAY_ENDPOINT must name the isolated Server');
  }
  return { endpoint, token: readTokenFile(process.env['DW_REPLAY_TOKEN_FILE']) };
}

const print = (value: unknown): void => void process.stdout.write(`${JSON.stringify(value)}\n`);

const commands: Record<string, { args: number; run: (...args: string[]) => Promise<void> | void }> = {
  identity: { args: 0, run: () => print(installedIdentity()) },
  worker: {
    args: 2,
    run: async (role, taskQueue) => {
      const worker = new Worker({
        ...connection(),
        taskQueue: taskQueue as string,
        workerId: `typescript-causes-${randomUUID()}`,
        ...(role === 'activity' ? { activities: [failWithCauses] } : { workflows: [observer] }),
      });
      const shutdown = new AbortController();
      process.once('SIGTERM', () => shutdown.abort());
      await worker.run({ signal: shutdown.signal });
    },
  },
  run: {
    args: 3,
    run: async (taskQueue, activityQueue, workflowId) => {
      const handle = await new Client(connection()).start(observer, { workflowId: workflowId as string, taskQueue: taskQueue as string, args: [{ activity_queue: activityQueue as string }] });
      print({ workflow_id: handle.workflowId, run_id: handle.runId, observed: await handle.result({ timeoutMs: 60_000 }) });
    },
  },
  export: {
    args: 3,
    run: async (workflowId, runId, file) => {
      const { endpoint, token } = connection();
      const path = `/api/workflows/${encodeURIComponent(workflowId as string)}/runs/${encodeURIComponent(runId as string)}/history/export`;
      const answer = await fetch(`${endpoint}${path}?schema=${ENVELOPE_SCHEMA}&schema_version=1`, {
        headers: { Authorization: `Bearer ${token}`, Accept: 'application/json', 'X-Durable-Workflow-Control-Plane-Version': '2' },
      });
      if (!answer.ok) {
        throw new Error(`the export answered ${answer.status}`);
      }
      writeFileSync(file as string, await answer.text());
      print({ ok: true });
    },
  },
  replay: {
    args: 1,
    run: async (file) => {
      const envelope = JSON.parse(readFileSync(file as string, 'utf8')) as { schema?: unknown; schema_version?: unknown; replay_body: { history_events: (HistoryEvent & { type: string })[] } };
      if (envelope.schema !== ENVELOPE_SCHEMA || envelope.schema_version !== 1) {
        throw new Error('the file is no portable history envelope');
      }
      const history = envelope.replay_body.history_events.map((event) => ({ ...event, event_type: event.type }));
      const start = history.find((event) => event.event_type === 'WorkflowStarted');
      const scheduled = history.find((event) => event.event_type === 'ActivityScheduled');
      const queue = String((scheduled?.payload['activity'] as Record<string, unknown> | undefined)?.['queue'] ?? start?.payload['queue'] ?? '');
      const result = await replay(observer, history, { input: [{ activity_queue: queue }], decodePayload: (payload) => fromEnvelope(payload) });
      if (result.outcome !== 'completed') {
        throw new Error(`the replay did not complete the workflow: ${JSON.stringify(result)}`);
      }
      print({ observed: result.result });
    },
  },
};

const [name = '', ...args] = process.argv.slice(2);
const command = Object.hasOwn(commands, name) ? commands[name] : undefined;
if (command === undefined || args.length !== command.args || args.includes('')) {
  process.stderr.write('usage: adapter.ts identity | worker activity|workflow QUEUE | run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID | export WORKFLOW_ID RUN_ID OUT_FILE | replay ENVELOPE_FILE\n');
  process.exit(2);
}
await command.run(...args);
