// A worker in a process of its own, for `frozen-worker.integration.ts` to
// freeze: `node frozen-worker.child.ts QUEUE activity|workflow`.

import { defineActivity, defineWorkflow, implementActivity, Worker } from '../../src/index.ts';

export const step = defineActivity<[], string>('frozen.step', { retryPolicy: { maxAttempts: 1 } });
export const flow = defineWorkflow('frozen.flow', async (ctx): Promise<string> => ctx.activity(step));

if (process.argv[1] === import.meta.filename) {
  const [queue = '', kind = ''] = process.argv.slice(2);
  await new Worker({
    endpoint: process.env['DW_SERVER_URL'] ?? '',
    token: process.env['DW_SERVER_TOKEN'] ?? '',
    taskQueue: queue,
    workerId: `${queue}-frozen`,
    // The poll stays open while the process stands still.
    pollTimeoutSeconds: 20,
    ...(kind === 'workflow' ? { workflows: [flow] } : { activities: [implementActivity(step, async () => { console.log('the activity runs here'); return 'frozen'; })] }),
    logger: { info: (message) => console.log(message), warn: (message, fields) => console.log(message, JSON.stringify(fields)) },
  }).run();
}
