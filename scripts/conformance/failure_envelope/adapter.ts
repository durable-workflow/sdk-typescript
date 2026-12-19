// The TypeScript adapter for the shared installed failure matrix
// (https://github.com/durable-workflow/.github/tree/main/conformance/failures/pairwise).
// It runs under Node.js type stripping and imports the SDK that
// scripts/conformance/install.sh installed from a packed tarball:
//
//   node adapter.ts identity
//   node adapter.ts worker activity QUEUE
//   node adapter.ts worker workflow QUEUE
//   node adapter.ts run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID
//
// Every command but `identity` reads the isolated Server's origin from
// DW_REPLAY_ENDPOINT and its token from the private file DW_REPLAY_TOKEN_FILE.
// Workers stop on SIGTERM.

import { randomUUID } from 'node:crypto';

import { Client } from '@durable-workflow/sdk/client';
import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { ActivityFailure, defineActivity, defineWorkflow, withActivityOptions } from '@durable-workflow/sdk/workflow';
import { ApplicationFailure } from '@durable-workflow/sdk';

import { installedIdentity, readTokenFile } from '../support.ts';

const WORKFLOW = 'conformance.failure.workflow';
const ACTIVITY = 'conformance.failure.activity';

/** What the receiving workflow observed, as the matrix compares it. */
interface Observed {
  exception_type: string | null;
  message: string;
  non_retryable: boolean;
  details_value: number;
}

const activity = defineActivity<[Record<string, never>], never>(ACTIVITY);

/**
 * The shared `retryable_outer_classification_keeps_inner_stop` case: a
 * retryable classified failure wraps an ordinary error, which wraps the
 * non-retryable `ledger.period_closed` failure with Avro long details 7.
 */
const failWithClassifiedError = implementActivity(activity, async (ctx, input) => {
  if (ctx.info.activityType !== ACTIVITY || input === null || typeof input !== 'object' || Object.keys(input).length !== 0) {
    throw new Error('expected the matrix activity and one empty map');
  }
  const inner = new ApplicationFailure('The ledger period is closed', { type: 'ledger.period_closed', nonRetryable: true, details: 7 });
  const wrapper = new Error('Failed to check ledger', { cause: inner });
  throw new ApplicationFailure('The invoice could not be posted', { type: 'billing.invoice_error', cause: wrapper });
});

const observer = defineWorkflow(WORKFLOW, async (ctx, input: { activity_queue: string }): Promise<Observed> => {
  try {
    await ctx.activity(withActivityOptions(activity, { taskQueue: input.activity_queue, retryPolicy: { maxAttempts: 2 } }), {});
  } catch (error) {
    if (!(error instanceof ActivityFailure)) {
      throw error;
    }
    const details = error.details;
    if (typeof details !== 'number' && typeof details !== 'bigint') {
      throw new Error('the producer failure did not carry Avro long details');
    }
    return { exception_type: error.failureType, message: error.message, non_retryable: error.nonRetryable, details_value: Number(details) };
  }
  throw new Error('the producer activity completed without its expected failure');
});

function connection(): { endpoint: string; token: string } {
  const endpoint = process.env['DW_REPLAY_ENDPOINT'];
  if (endpoint === undefined || endpoint === '') {
    throw new Error('DW_REPLAY_ENDPOINT must name the isolated Server');
  }
  return { endpoint, token: readTokenFile(process.env['DW_REPLAY_TOKEN_FILE']) };
}

async function runWorker(role: 'activity' | 'workflow', queue: string): Promise<void> {
  const { endpoint, token } = connection();
  const worker = new Worker({
    endpoint,
    token,
    taskQueue: queue,
    workerId: `typescript-failure-${randomUUID()}`,
    ...(role === 'activity' ? { activities: [failWithClassifiedError] } : { workflows: [observer] }),
  });
  const shutdown = new AbortController();
  process.once('SIGTERM', () => shutdown.abort());
  process.once('SIGINT', () => shutdown.abort());
  await worker.run({ signal: shutdown.signal });
}

async function startObserver(workflowQueue: string, activityQueue: string, workflowId: string): Promise<void> {
  const { endpoint, token } = connection();
  const client = new Client({ endpoint, token });
  const signal = AbortSignal.timeout(60_000);
  const handle = await client.start(observer, { workflowId, taskQueue: workflowQueue, args: [{ activity_queue: activityQueue }], signal });
  const observed = await handle.result({ signal });
  process.stdout.write(`${JSON.stringify({ workflow_id: handle.workflowId, run_id: handle.runId, observed })}\n`);
}

const args = process.argv.slice(2);
if (args.length === 1 && args[0] === 'identity') {
  process.stdout.write(`${JSON.stringify(installedIdentity())}\n`);
} else if (args.length === 3 && args[0] === 'worker' && (args[1] === 'activity' || args[1] === 'workflow') && args[2] !== '') {
  await runWorker(args[1], args[2] as string);
} else if (args.length === 4 && args[0] === 'run' && args.slice(1).every((value) => value !== '')) {
  await startObserver(args[1] as string, args[2] as string, args[3] as string);
} else {
  process.stderr.write('usage: adapter.ts identity | worker activity|workflow QUEUE | run WORKFLOW_QUEUE ACTIVITY_QUEUE WORKFLOW_ID\n');
  process.exit(2);
}
