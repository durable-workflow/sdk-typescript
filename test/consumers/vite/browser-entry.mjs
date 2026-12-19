// What a browser app would import: the client and the workflow references.
import { encodePayload } from '@durable-workflow/sdk';
import { Client } from '@durable-workflow/sdk/client';
import { defineWorkflow } from '@durable-workflow/sdk/workflow';

export const greeter = defineWorkflow('vite.greeter', async () => null);
export function connect(endpoint) {
  return new Client({ endpoint });
}
export const payload = encodePayload({ from: 'the browser' });
