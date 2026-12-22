// Runs activities across the worker's own heartbeats, and across a Server
// outage, with the installed SDK and default worker settings:
//
//   DW_ENDPOINT=... DW_AUTH_TOKEN=... node driver.ts heartbeats
//   DW_ENDPOINT=... DW_AUTH_TOKEN=... node driver.ts outage RUNNING_FILE
//
// `heartbeats` runs one activity that spans several heartbeats and, on a
// second worker, a row of short ones, so that some of them are running when
// a heartbeat is sent. `outage` creates RUNNING_FILE once its activity runs;
// the caller then stops the Server and starts it again.
//
// Every activity must start once, no report may be refused, and every
// workflow must complete. Prints one JSON line per case and exits with 1
// when one fails. Only a real Server shows this: it puts a worker's running
// activities back in the queue when the worker registers again.

import { randomUUID } from 'node:crypto';
import { writeFileSync } from 'node:fs';

import { Client, defineActivity, defineWorkflow, implementActivity, Worker } from '@durable-workflow/sdk';

import { installedIdentity } from '../support.ts';

const connection = { endpoint: process.env['DW_ENDPOINT'] as string, token: process.env['DW_AUTH_TOKEN'] as string };
const work = defineActivity<[number, number], number>('running-activity.work');
const sequence = defineWorkflow('running-activity.sequence', async (ctx, count: number, seconds: number): Promise<number> => {
  let done = 0;
  for (let index = 0; index < count; index++) {
    done += (await ctx.activity(work, index, seconds)) === index ? 1 : 0;
  }
  return done;
});

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** Runs `count` activities of `seconds` seconds, one after the other, and reports whether each ran once. */
async function runCase(name: string, count: number, seconds: number, limitSeconds: number, onStart?: () => void): Promise<boolean> {
  const id = `${name}-${randomUUID()}`;
  const starts = new Array<number>(count).fill(0);
  const warnings: string[] = [];
  const warn = (message: string, fields?: Record<string, unknown>): void => {
    warnings.push(`${message} ${JSON.stringify(fields ?? {})}`);
  };
  const worker = new Worker({
    ...connection,
    taskQueue: id,
    workflows: [sequence],
    activities: [
      implementActivity(work, async (_context, index, duration) => {
        starts[index] = (starts[index] as number) + 1;
        onStart?.();
        await sleep(duration * 1000);
        return index;
      }),
    ],
    logger: { warn, error: warn },
  });
  const running = worker.run();
  running.catch((error: unknown) => {
    warn('worker failed', { error: String(error) });
  });
  const client = new Client(connection);
  const deadline = Date.now() + limitSeconds * 1000;
  while (worker.registration === null && Date.now() < deadline) {
    await sleep(50);
  }
  const handle = await client.start(sequence, { workflowId: id, taskQueue: id, args: [count, seconds] });
  let status = 'unknown';
  while (Date.now() < deadline) {
    try {
      const description = await handle.describe();
      status = description.status;
      if (description.isTerminal) {
        break;
      }
    } catch {
      // The Server is down during `outage`.
    }
    await sleep(500);
  }
  worker.shutdown();
  await running.catch(() => undefined);
  const refused = warnings.filter((warning) => warning.includes('was refused'));
  const passed = status === 'completed' && starts.every((started) => started === 1) && refused.length === 0;
  console.log(JSON.stringify({ case: name, result: passed ? 'pass' : 'fail', sdk: installedIdentity().version, status, starts, warnings }));
  return passed;
}

const [mode, runningFile] = process.argv.slice(2);
let results: boolean[];
if (mode === 'heartbeats') {
  // The Server asks for a heartbeat every 10 seconds.
  results = await Promise.all([runCase('spans-heartbeats', 1, 35, 60), runCase('short-at-heartbeat', 10, 2.5, 60)]);
} else if (mode === 'outage' && runningFile !== undefined) {
  results = [await runCase('server-outage', 1, 70, 120, () => writeFileSync(runningFile, ''))];
} else {
  console.error('usage: node driver.ts heartbeats | outage RUNNING_FILE');
  process.exit(2);
}
process.exit(results.every(Boolean) ? 0 : 1);
