// Type-level checks of the public API through each subpath. Each line
// marked as an expected error must fail to compile, which shows the types
// are real rather than `any`.
import { decodePayload, encodePayload, type PayloadValue } from '@durable-workflow/sdk';
import { Client, type WorkflowHandle, WorkflowFailedError } from '@durable-workflow/sdk/client';
import { replay, type ActivationResult, type HistoryEvent } from '@durable-workflow/sdk/testing';
import { implementActivity, Worker, type WorkerOptions } from '@durable-workflow/sdk/worker';
import { defineActivity, defineSignal, defineWorkflow, type WorkflowContext } from '@durable-workflow/sdk/workflow';

const charge = defineActivity<[string, number], string>('orders.charge');
const approve = defineSignal<[string]>('orders.approve');

export const fulfil = defineWorkflow(
  'orders.fulfil',
  async (ctx: WorkflowContext, orderId: string, amount: number) => {
    const receipt: string = await ctx.activity(charge, orderId, amount);
    // @ts-expect-error the activity takes a string and a number
    void ctx.activity(charge, amount, orderId);
    const [approver] = await ctx.waitForSignal(approve);
    return { orderId, receipt, approver };
  },
  { signals: [approve] },
);

const options: WorkerOptions = {
  endpoint: 'http://localhost:8080',
  taskQueue: 'orders',
  workflows: [fulfil],
  activities: [implementActivity(charge, async (_ctx, orderId, amount) => `${orderId}-${amount.toFixed(2)}`)],
};
export const worker = new Worker(options);
// @ts-expect-error taskQueue is required
export const broken: WorkerOptions = { endpoint: 'http://localhost:8080' };

export async function start(client: Client): Promise<{ orderId: string; receipt: string; approver: string | undefined }> {
  const handle: WorkflowHandle<{ orderId: string; receipt: string; approver: string | undefined }> = await client.start(fulfil, {
    workflowId: 'order-1',
    taskQueue: 'orders',
    args: ['order-1', 10],
  });
  // @ts-expect-error the arguments must match the workflow
  await client.start(fulfil, { workflowId: 'order-2', taskQueue: 'orders', args: [10, 'order-2'] });
  try {
    return await handle.result();
  } catch (error) {
    if (error instanceof WorkflowFailedError) {
      throw new Error(error.message);
    }
    throw error;
  }
}

export const value: PayloadValue = decodePayload(encodePayload({ a: [1, 'b'] }));
export const history: HistoryEvent[] = [{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }];
export const replayed: Promise<ActivationResult> = replay(fulfil, history, { input: ['order-1', 10] });
