// The workflows of the recorded replay fixtures in this directory. The live
// suite (test/integration) runs them against a real Native Server and can
// write the fixtures; test/workflow/replay-fixtures.test.ts replays them.

import { defineActivity, defineSignal, defineWorkflow } from '../../../../src/index.ts';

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

export const ping = defineSignal<[string]>('it.external.ping');

/** Waits for one `ping` and returns its value. */
export const receiver = defineWorkflow(
  'it.external.receiver',
  async (ctx) => {
    const [value] = await ctx.waitForSignal(ping);
    return value;
  },
  { signals: [ping] },
);

/**
 * Signals `target` (delivered), a workflow id that does not exist
 * (`target_not_found`) and itself (`rejected` / `self_target`), logging
 * each outcome, and returns the three results.
 */
export const sender = defineWorkflow('it.external.sender', async (ctx, target: string) => {
  const delivered = await ctx.signalExternalWorkflow(target, ping, 'from-sender');
  ctx.logger.info('delivered', { outcome: delivered.outcome });
  const missing = await ctx.signalExternalWorkflow(`${target}-missing`, ping, 'nobody');
  ctx.logger.info('missing', { outcome: missing.outcome });
  const self = await ctx.signalExternalWorkflow(ctx.workflowId, ping, 'me');
  ctx.logger.info('self', { outcome: self.outcome });
  return { delivered, missing, self };
});
