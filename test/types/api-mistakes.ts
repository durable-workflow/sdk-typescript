// Checked by `npm run typecheck` only: mistakes that must not compile.

import { type Client, defineActivity, defineServiceOperation, defineSignal, defineUpdate, defineWorkflow, implementActivity } from '../../src/index.ts';
import type { WorkflowTestEnvironment } from '../../src/testing/index.ts';

const charge = defineActivity<[amount: number], { id: string; paid: boolean }>('charge');
const rename = defineUpdate<[name: string], { name: string }>('rename');
const paid = defineSignal<[amount: number]>('paid');
const quote = defineServiceOperation<[item: string], number>('shop', 'prices', 'quote', { namespace: 'shop' });
const child = defineWorkflow('child', async (_ctx, _name: string) => 1);
const optional = defineWorkflow('optional', async (_ctx, name?: string) => name ?? '');
const loose = defineWorkflow('loose', async (_ctx, ...names: string[]) => names.length);

// @ts-expect-error a field of the result is missing, with the parameters declared
implementActivity(charge, async (_ctx, amount: number) => ({ id: String(amount) }));
// @ts-expect-error null isn't the result
implementActivity(charge, (_ctx, _amount: number) => null);

export const flow = defineWorkflow('flow', async (ctx) => {
  // @ts-expect-error a field of the answer is missing
  ctx.setUpdateHandler(rename, (_name: string) => ({}));
  await ctx.child(child, { args: ['a'] });
  await ctx.child(optional);
  await ctx.child(loose, { workflowId: 'l' });
  // @ts-expect-error the child takes an argument
  await ctx.child(child);
  // @ts-expect-error the operation takes an argument
  await ctx.serviceOperation(quote, { namespace: 'other' });
  await ctx.serviceOperation(quote, { args: ['book'], duplicatePolicy: 'use-existing' });
});

export async function starts(client: Client, env: WorkflowTestEnvironment): Promise<void> {
  const options = { workflowId: 'w', taskQueue: 'q' };
  await client.start(child, { ...options, args: ['a'] });
  await client.start(optional, options);
  await client.start('by-name', options);
  // @ts-expect-error the workflow takes an argument
  await client.start(child, options);
  // @ts-expect-error the signal takes an argument
  await client.handle('w').signal(paid);
  // @ts-expect-error the workflow takes an argument
  await env.start(child);
  // @ts-expect-error the mock's result is a number
  env.mockChildWorkflow(child, () => 'one');
}

