import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

// Wire names are explicit strings, shared with workers in any language.
export const charge = defineActivity<[orderId: string, amount: number], string>('orders.charge', {
  startToCloseTimeout: 30, // seconds one attempt may take
  retryPolicy: { maxAttempts: 5, backoffSeconds: [1, 5, 30] }, // without it, there is one attempt
});

export const fulfil = defineWorkflow('orders.fulfil', async (ctx, orderId: string, amount: number) => {
  const receipt = await ctx.activity(charge, orderId, amount);
  await ctx.sleep(5); // a durable timer, in whole seconds
  return { orderId, receipt };
});
