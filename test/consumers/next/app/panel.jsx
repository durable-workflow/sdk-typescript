'use client';

// A client component: the client and workflow entries go into the browser
// bundle, which must build without Node.js built-ins.
import { Client } from '@durable-workflow/sdk/client';
import { defineWorkflow } from '@durable-workflow/sdk/workflow';

const greeter = defineWorkflow('next.greeter', async () => null);

export function Panel() {
  const client = new Client({ endpoint: 'https://server.test' });
  return <p id="client">{`${typeof client.start} ${greeter.name}`}</p>;
}
