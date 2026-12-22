import { implementActivity, Worker } from '@durable-workflow/sdk/worker';
import { charge, order, ship } from './workflows.ts';

const worker = new Worker({
  endpoint: 'http://localhost:8080',
  token: 'dev-token',
  taskQueue: 'orders',
  workflows: [order],
  activities: [
    implementActivity(charge, (_ctx, id) => {
      console.log(`Charging for order ${id}`);
    }),
    implementActivity(ship, (_ctx, id) => {
      console.log(`Shipping order ${id}`);
      return `tracking-${id}`;
    }),
  ],
});

const stop = new AbortController();
process.once('SIGINT', () => stop.abort()); // Ctrl+C
process.once('SIGTERM', () => stop.abort());
await worker.run({ signal: stop.signal });
