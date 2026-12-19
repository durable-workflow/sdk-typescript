// The client and workflow entries type-check with Web APIs only.
import { Client, type ClientOptions } from '@durable-workflow/sdk/client';
import { replay } from '@durable-workflow/sdk/testing';
import { defineActivity, defineWorkflow } from '@durable-workflow/sdk/workflow';

const greet = defineActivity<[string], string>('edge.greet');
export const greeter = defineWorkflow('edge.greeter', async (ctx, name: string) => ctx.activity(greet, name));

const options: ClientOptions = { endpoint: 'https://example.test', fetch: (input, init) => fetch(input, init) };
export const client = new Client(options);
export const started = client.start(greeter, { workflowId: 'edge-1', taskQueue: 'edge', args: ['ada'] });
export const replayed = replay(greeter, [], { input: ['ada'] });
