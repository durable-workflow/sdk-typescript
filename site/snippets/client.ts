import { Client } from '@durable-workflow/sdk/client';
import { fulfil } from './workflows.ts';

const client = new Client({ endpoint: 'http://localhost:8080', token: process.env.DW_OPERATOR_TOKEN });

const handle = await client.start(fulfil, {
  workflowId: 'order-42',
  taskQueue: 'orders',
  args: ['order-42', 1999],
});
const { receipt } = await handle.result();
console.log(receipt); // 'receipt-order-42-1999'
