import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

// Names and options of the activities, which worker.ts implements.
const options = {
  startToCloseTimeout: 30, // seconds one attempt may take
  retryPolicy: { maxAttempts: 5, backoffSeconds: [1, 5, 30] },
};
export const charge = defineActivity<[id: string]>('charge', options);
export const ship = defineActivity<[id: string], string>('ship', options);

// homepage:start
export const order = defineWorkflow(
  'order',
  async (ctx, id: string) => {
    // The Server records each finished step.
    // After a crash, the workflow goes on
    // from there.
    await ctx.activity(charge, id);

    // 30 seconds or three days:
    // no process has to stay up.
    await ctx.sleep(30);

    return ctx.activity(ship, id);
  },
);
// homepage:end
