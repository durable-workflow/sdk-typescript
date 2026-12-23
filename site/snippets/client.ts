import { Client } from '@durable-workflow/sdk/client';
import { order } from './workflows.ts';

const client = new Client({ endpoint: 'http://localhost:8080', token: 'dev-token' });
const id = process.argv[2] ?? '1001';

const handle = await client.start(order, {
  workflowId: `order-${id}`, // each workflow ID can be used once
  taskQueue: 'orders', // the worker's task queue
  args: [id],
});
console.log(`Order ${id} is placed`);
const tracking = await handle.result();
console.log(`Order ${id} is shipped: ${tracking}`);
