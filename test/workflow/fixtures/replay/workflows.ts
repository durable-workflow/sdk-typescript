// The workflows of the recorded replay fixtures in this directory. The live
// suite (test/integration) runs them against a real Native Server and can
// write the fixtures; test/workflow/replay-fixtures.test.ts replays them.

import { defineActivity, defineWorkflow } from '../../../../src/index.ts';

export const echo = defineActivity<[number], number>('it.identity.echo');

/** Logs, runs an activity and a timer, continues as new once, and returns its identity. */
export const chain = defineWorkflow('it.identity.chain', async (ctx, round: number) => {
  ctx.logger.info('round', { round });
  const echoed = await ctx.activity(echo, round);
  await ctx.sleep(1);
  ctx.logger.info('echoed', { echoed });
  if (round < 2) {
    await ctx.continueAsNew([round + 1]);
  }
  return { workflowId: ctx.workflowId, runId: ctx.runId, round };
});
